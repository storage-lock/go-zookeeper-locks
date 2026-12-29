package zookeeper_locks

// T4 回归测试：本包此前建立工厂时固定 `NewZookeeperStorageOptions().SetConnectionManager(...)`，
// StorageOptions 没有任何对外注入时间源的通路。ZooKeeper 没有时间 API，
// go-zookeeper-storage 声明 CapabilityReliableTime 靠本机时间代偿，节点间时钟未对齐时
// Sweep/SweepStale（走 storage.GetTime）会判错租约是否过期。
// 改为包级可替换的默认时间源（currentTimeProvider/SetDefaultTimeProvider）后，
// 这里证明：默认不注入、显式注入会透传到 StorageOptions、清缓存后换时间源生效、
// WithStorageOptions 入口可直接指定时间源与 KeyPrefix。

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/go-zookeeper/zk"

	"github.com/golang-infrastructure/go-iterator"
	zookeeper_storage "github.com/storage-lock/go-zookeeper-storage"
	"github.com/storage-lock/go-storage"
	storage_lock "github.com/storage-lock/go-storage-lock"
	"github.com/stretchr/testify/assert"
)

type t4FixedProvider struct {
	mu    sync.Mutex
	value time.Time
	calls int
}

func (p *t4FixedProvider) GetTime(ctx context.Context) (time.Time, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls++
	return p.value, nil
}

func (p *t4FixedProvider) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.calls
}

// t4MemStorage 满足 CAS+原子删除的内存存储，GetTime 委托注入的时间源，
// 用于把「工厂传给 StorageOptions 的时间源」透传到可观测的位置，同时不依赖真实 ZK。
type t4MemStorage struct {
	mu   sync.Mutex
	data map[string]string
	vers map[string]storage.Version
	tp   storage.TimeProvider
}

func newT4MemStorage(tp storage.TimeProvider) *t4MemStorage {
	return &t4MemStorage{data: map[string]string{}, vers: map[string]storage.Version{}, tp: tp}
}

func (m *t4MemStorage) GetName() string { return "t4-mem-storage" }
func (m *t4MemStorage) Capabilities() []storage.StorageCapability {
	return []storage.StorageCapability{storage.CapabilityCAS, storage.CapabilityReliableTime, storage.CapabilityAtomicDelete}
}
func (m *t4MemStorage) Init(ctx context.Context) error  { return nil }
func (m *t4MemStorage) Close(ctx context.Context) error { return nil }
func (m *t4MemStorage) GetTime(ctx context.Context) (time.Time, error) {
	return m.tp.GetTime(ctx)
}
func (m *t4MemStorage) Get(ctx context.Context, lockId string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	v, ok := m.data[lockId]
	if !ok {
		return "", storage_lock.ErrLockNotFound
	}
	return v, nil
}
func (m *t4MemStorage) CreateWithVersion(ctx context.Context, lockId string, version storage.Version, info *storage.LockInformation) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.data[lockId]; ok {
		return storage_lock.ErrLockAlreadyExists
	}
	m.data[lockId] = info.ToJsonString()
	m.vers[lockId] = version
	return nil
}
func (m *t4MemStorage) UpdateWithVersion(ctx context.Context, lockId string, expected, newVersion storage.Version, info *storage.LockInformation) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	v, ok := m.vers[lockId]
	if !ok || v != expected {
		return storage_lock.ErrVersionMiss
	}
	m.data[lockId] = info.ToJsonString()
	m.vers[lockId] = newVersion
	return nil
}
func (m *t4MemStorage) DeleteWithVersion(ctx context.Context, lockId string, expected storage.Version, info *storage.LockInformation) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	v, ok := m.vers[lockId]
	if !ok {
		return storage_lock.ErrLockNotFound
	}
	if v != expected {
		return storage_lock.ErrVersionMiss
	}
	delete(m.data, lockId)
	delete(m.vers, lockId)
	return nil
}
func (m *t4MemStorage) List(ctx context.Context) (iterator.Iterator[*storage.LockInformation], error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	infos := make([]*storage.LockInformation, 0, len(m.data))
	for _, s := range m.data {
		info, err := storage.LockInformationFromJsonString(s)
		if err != nil {
			return nil, err
		}
		infos = append(infos, info)
	}
	return iterator.FromSlice(infos), nil
}

// t4Setup 清空工厂缓存，并在收尾时再清一次。
func t4Setup(t *testing.T) {
	t.Helper()
	_ = ShutdownAllFactories(context.Background())
	t.Cleanup(func() { _ = ShutdownAllFactories(context.Background()) })
}

// t4Conn 返回一个给工厂当缓存 key 用的 zk 连接：指向不存在的端口，zk.Connect
// 是异步的不会在此报错，不会被本测试真的用来读写；一旦连上也无妨。
// 注意：零值 &zk.Conn{} 不能用于这条路径——ConnectionManager.Shutdown 会调
// zk.Conn.Close()，而 Close 内部 close(c.shouldQuit) 对零值连接是 nil channel panic。
// zk.Connect 返回的 Conn 的 Close 是 shouldQuitOnce 保护的，可重复调用。
func t4Conn(t *testing.T) *zk.Conn {
	t.Helper()
	c, _, err := zk.Connect([]string{"127.0.0.1:19998"}, time.Second)
	if err != nil {
		t.Fatalf("构造测试用 zk 连接失败: %v", err)
	}
	t.Cleanup(c.Close)
	return c
}

// t4SwapCtor 用内存存储替换双入口共用的构造桩，并把工厂传给 StorageOptions
// 的时间源记到 sink。provider 为 nil 时内存存储使用固定时间，但不会塞进 sink。
func t4SwapCtor(t *testing.T, provider storage.TimeProvider, sink *storage.TimeProvider) {
	t.Helper()
	memTP := provider
	if memTP == nil {
		memTP = &t4FixedProvider{value: time.Date(2026, 12, 25, 10, 20, 30, 123456789, time.UTC)}
	}
	mem := newT4MemStorage(memTP)
	old := newZookeeperStorage
	newZookeeperStorage = func(ctx context.Context, options *zookeeper_storage.ZookeeperStorageOptions) (storage.Storage, error) {
		if assert.NotNil(t, options) {
			*sink = options.TimeProvider
		}
		return mem, nil
	}
	t.Cleanup(func() { newZookeeperStorage = old })
}

func TestT4_TimeProvider_DefaultIsNil(t *testing.T) {
	orig := currentTimeProvider()
	defer SetDefaultTimeProvider(orig)

	assert.Nil(t, currentTimeProvider(), "默认不注入：沿用 go-zookeeper-storage 的本机时间")

	custom := &t4FixedProvider{value: time.Unix(1790000000, 0)}
	SetDefaultTimeProvider(custom)
	assert.Equal(t, custom, currentTimeProvider())

	SetDefaultTimeProvider(nil)
	assert.Nil(t, currentTimeProvider())
}

func TestT4_TimeProvider_ConcurrentSwapIsRaceFree(t *testing.T) {
	orig := currentTimeProvider()
	defer SetDefaultTimeProvider(orig)

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			_ = currentTimeProvider()
		}()
		go func(seed int) {
			defer wg.Done()
			SetDefaultTimeProvider(&t4FixedProvider{value: time.Unix(int64(seed), 0)})
		}(i)
	}
	wg.Wait()
	SetDefaultTimeProvider(orig)
}

func TestT4_TimeProvider_PassthroughToStorageOptions(t *testing.T) {
	orig := currentTimeProvider()
	defer SetDefaultTimeProvider(orig)
	ctx := context.Background()
	t4Setup(t)

	injected := &t4FixedProvider{value: time.Date(2026, 12, 25, 10, 20, 30, 0, time.UTC)}
	SetDefaultTimeProvider(injected)

	// client 入口
	var got storage.TimeProvider
	t4SwapCtor(t, injected, &got)
	_, err := GetZookeeperLockFactoryByClient(ctx, t4Conn(t))
	assert.NoError(t, err)
	assert.Equal(t, injected, got, "client 入口必须把 SetDefaultTimeProvider 注入的时间源透传给 ZookeeperStorageOptions")

	// hosts 入口（两套 BeanFactory 各自缓存）
	var gotHosts storage.TimeProvider
	t4SwapCtor(t, injected, &gotHosts)
	_, err = GetZookeeperLockFactoryByHosts(ctx, []string{"127.0.0.1:19998"})
	assert.NoError(t, err)
	assert.Equal(t, injected, gotHosts, "hosts 入口同样必须透传")
}

func TestT4_TimeProvider_DefaultNilIsNotForcedIntoOptions(t *testing.T) {
	orig := currentTimeProvider()
	defer SetDefaultTimeProvider(orig)
	ctx := context.Background()
	t4Setup(t)

	SetDefaultTimeProvider(nil)
	got := storage.TimeProvider(&t4FixedProvider{}) // 预置哨兵，证明未被覆盖
	t4SwapCtor(t, nil, &got)
	_, err := GetZookeeperLockFactoryByClient(ctx, t4Conn(t))
	assert.NoError(t, err)
	assert.Nil(t, got, "默认 nil 时不应把任何时间源塞进 StorageOptions")
}

func TestT4_TimeProvider_CachedFactoryKeepsOldProviderUntilShutdown(t *testing.T) {
	orig := currentTimeProvider()
	defer SetDefaultTimeProvider(orig)
	ctx := context.Background()
	t4Setup(t)

	first := &t4FixedProvider{value: time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)}
	SetDefaultTimeProvider(first)
	var gotFirst storage.TimeProvider
	// 同一个缓存 key 贯穿三步：BeanFactory 按 *zk.Conn 指针（换 key 大小写）缓存
	conn := t4Conn(t)

	t4SwapCtor(t, first, &gotFirst)
	_, err := GetZookeeperLockFactoryByClient(ctx, conn)
	assert.NoError(t, err)
	assert.Equal(t, first, gotFirst)

	second := &t4FixedProvider{value: time.Date(2026, 12, 25, 11, 0, 0, 0, time.UTC)}
	SetDefaultTimeProvider(second)
	var gotCached storage.TimeProvider
	t4SwapCtor(t, second, &gotCached)
	_, err = GetZookeeperLockFactoryByClient(ctx, conn)
	assert.NoError(t, err)
	assert.Nil(t, gotCached, "缓存命中不应重建工厂")

	assert.NoError(t, ShutdownAllFactories(ctx))
	var gotNew storage.TimeProvider
	t4SwapCtor(t, second, &gotNew)
	_, err = GetZookeeperLockFactoryByClient(ctx, conn)
	assert.NoError(t, err)
	assert.Equal(t, second, gotNew)
}

func TestT4_StorageOptionsEntry_ExplicitOptionsWin(t *testing.T) {
	orig := currentTimeProvider()
	defer SetDefaultTimeProvider(orig)
	ctx := context.Background()

	// 显式 StorageOptions 未设置 TimeProvider：保持 nil，不强行注入包级默认
	t4Setup(t)
	SetDefaultTimeProvider(&t4FixedProvider{value: time.Date(2026, 12, 25, 9, 0, 0, 0, time.UTC)})
	var got storage.TimeProvider
	t4SwapCtor(t, nil, &got)
	options := zookeeper_storage.NewZookeeperStorageOptions().SetKeyPrefix("t4-prefix")
	_, err := GetZookeeperLockFactoryByClientWithStorageOptions(ctx, t4Conn(t), options)
	assert.NoError(t, err)
	assert.Nil(t, got)
	assert.Equal(t, "t4-prefix", options.KeyPrefix)

	// 显式设置时间源时原样生效
	t4Setup(t)
	explicit := &t4FixedProvider{value: time.Date(2026, 12, 25, 13, 0, 0, 0, time.UTC)}
	var got2 storage.TimeProvider
	t4SwapCtor(t, explicit, &got2)
	options2 := zookeeper_storage.NewZookeeperStorageOptions().SetTimeProvider(explicit)
	_, err = GetZookeeperLockFactoryByClientWithStorageOptions(ctx, t4Conn(t), options2)
	assert.NoError(t, err)
	assert.Equal(t, explicit, got2)
}

func TestT4_LockUsesInjectedTime(t *testing.T) {
	orig := currentTimeProvider()
	defer SetDefaultTimeProvider(orig)
	ctx := context.Background()
	t4Setup(t)

	injected := &t4FixedProvider{value: time.Date(2026, 12, 25, 10, 20, 30, 0, time.UTC)}
	SetDefaultTimeProvider(injected)
	var got storage.TimeProvider
	t4SwapCtor(t, injected, &got)
	factory, err := GetZookeeperLockFactoryByClient(ctx, t4Conn(t))
	assert.NoError(t, err)
	assert.Equal(t, injected, got)

	options := storage_lock.NewStorageLockOptionsWithLockId("t4-zk-lock")
	lock, err := factory.CreateLockWithOptions(options)
	assert.NoError(t, err)
	assert.NotNil(t, lock)
	assert.NoError(t, lock.Lock(ctx, "t4-owner"))
	assert.Greater(t, injected.count(), 0, "锁的时间必须来自注入的时间源")
	assert.NoError(t, lock.UnLock(ctx, "t4-owner"))
}

func TestT4_NilClientAndEmptyHostsRejected(t *testing.T) {
	ctx := context.Background()
	_, err := GetZookeeperLockFactoryByClient(ctx, nil)
	assert.Error(t, err)
	_, err = NewZookeeperLockByClient(ctx, nil, "x")
	assert.Error(t, err)
	_, err = GetZookeeperLockFactoryByClientWithStorageOptions(ctx, nil, nil)
	assert.Error(t, err)
	_, err = GetZookeeperLockFactoryByHosts(ctx, nil)
	assert.Error(t, err)
	_, err = GetZookeeperLockFactoryByHostsWithStorageOptions(ctx, nil, nil)
	assert.Error(t, err)
}
