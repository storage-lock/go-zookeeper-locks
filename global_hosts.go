package zookeeper_locks

import (
	"context"
	"fmt"

	"strings"

	"github.com/go-zookeeper/zk"
	zookeeper_storage "github.com/storage-lock/go-zookeeper-storage"
	storage_lock "github.com/storage-lock/go-storage-lock"
	storage_lock_factory "github.com/storage-lock/go-storage-lock-factory"
)

var hostsStorageLockFactoryBeanFactory *storage_lock_factory.StorageLockFactoryBeanFactory[string, *zk.Conn] = storage_lock_factory.NewStorageLockFactoryBeanFactory[string, *zk.Conn]()

func NewZookeeperLockByHosts(ctx context.Context, hosts []string, lockId string) (*storage_lock.StorageLock, error) {
	factory, err := GetZookeeperLockFactoryByHosts(ctx, hosts)
	if err != nil {
		return nil, err
	}
	return factory.CreateLock(lockId)
}

func NewZookeeperLockByHostsWithOptions(ctx context.Context, hosts []string, options *storage_lock.StorageLockOptions) (*storage_lock.StorageLock, error) {
	factory, err := GetZookeeperLockFactoryByHosts(ctx, hosts)
	if err != nil {
		return nil, err
	}
	return factory.CreateLockWithOptions(options)
}

// hostsKey 将服务器列表转为缓存 key
func hostsKey(hosts []string) string {
	return strings.Join(hosts, ",")
}

func GetZookeeperLockFactoryByHosts(ctx context.Context, hosts []string) (*storage_lock_factory.StorageLockFactory[*zk.Conn], error) {
	if len(hosts) == 0 {
		return nil, fmt.Errorf("hosts can not empty")
	}
	key := hostsKey(hosts)
	return hostsStorageLockFactoryBeanFactory.GetOrInit(ctx, key, func(ctx context.Context) (*storage_lock_factory.StorageLockFactory[*zk.Conn], error) {
		connectionManager := zookeeper_storage.NewZookeeperConnectionManagerFromHosts(hosts)
		options := zookeeper_storage.NewZookeeperStorageOptions().SetConnectionManager(connectionManager)
		if tp := currentTimeProvider(); tp != nil {
			options.SetTimeProvider(tp)
		}
		// newZookeeperStorage 定义在 global_client.go，双入口共用以便单测统一注入
		storage, err := newZookeeperStorage(ctx, options)
		if err != nil {
			return nil, err
		}
		factory := storage_lock_factory.NewStorageLockFactory(storage, options.ConnectionManager)
		return factory, nil
	})
}

// GetZookeeperLockFactoryByHostsWithStorageOptions 与 GetZookeeperLockFactoryByHosts 相同，
// 可额外指定底层 ZookeeperStorage 的可选参数（TimeProvider、KeyPrefix 等）。
//
// 注意：工厂按 hosts 单例缓存，第一次初始化后这些参数不再生效；
// 想换时间源/KeyPrefix 请先 ShutdownAllFactories 再重建。
func GetZookeeperLockFactoryByHostsWithStorageOptions(ctx context.Context, hosts []string, options *zookeeper_storage.ZookeeperStorageOptions) (*storage_lock_factory.StorageLockFactory[*zk.Conn], error) {
	if len(hosts) == 0 {
		return nil, fmt.Errorf("hosts can not empty")
	}
	if options == nil {
		options = zookeeper_storage.NewZookeeperStorageOptions()
	}
	key := hostsKey(hosts)
	return hostsStorageLockFactoryBeanFactory.GetOrInit(ctx, key, func(ctx context.Context) (*storage_lock_factory.StorageLockFactory[*zk.Conn], error) {
		options.SetConnectionManager(zookeeper_storage.NewZookeeperConnectionManagerFromHosts(hosts))
		storage, err := newZookeeperStorage(ctx, options)
		if err != nil {
			return nil, err
		}
		return storage_lock_factory.NewStorageLockFactory[*zk.Conn](storage, options.ConnectionManager), nil
	})
}

// NewZookeeperLockByHostsWithStorageOptions 从 hosts + 底层存储选项 + 锁选项创建锁。
func NewZookeeperLockByHostsWithStorageOptions(ctx context.Context, hosts []string, lockId string, storageOptions *zookeeper_storage.ZookeeperStorageOptions, options *storage_lock.StorageLockOptions) (*storage_lock.StorageLock, error) {
	factory, err := GetZookeeperLockFactoryByHostsWithStorageOptions(ctx, hosts, storageOptions)
	if err != nil {
		return nil, err
	}
	if options == nil {
		return factory.CreateLock(lockId)
	}
	return factory.CreateLockWithOptions(options)
}
