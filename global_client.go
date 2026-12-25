package zookeeper_locks

import (
	"context"
	"fmt"

	"github.com/go-zookeeper/zk"
	zookeeper_storage "github.com/storage-lock/go-zookeeper-storage"
	"github.com/storage-lock/go-storage"
	storage_lock "github.com/storage-lock/go-storage-lock"
	storage_lock_factory "github.com/storage-lock/go-storage-lock-factory"
)

var clientStorageLockFactoryBeanFactory *storage_lock_factory.StorageLockFactoryBeanFactory[*zk.Conn, *zk.Conn] = storage_lock_factory.NewStorageLockFactoryBeanFactory[*zk.Conn, *zk.Conn]()

// newZookeeperStorage 指向 zookeeper_storage.NewZookeeperStorage，包级变量以便单测注入构造失败，
// 覆盖 GetOrInit initFunc 的错误分支。client/hosts 双入口共用。
var newZookeeperStorage = func(ctx context.Context, options *zookeeper_storage.ZookeeperStorageOptions) (storage.Storage, error) {
	return zookeeper_storage.NewZookeeperStorage(ctx, options)
}

func NewZookeeperLockByClient(ctx context.Context, client *zk.Conn, lockId string) (*storage_lock.StorageLock, error) {
	factory, err := GetZookeeperLockFactoryByClient(ctx, client)
	if err != nil {
		return nil, err
	}
	return factory.CreateLock(lockId)
}

func NewZookeeperLockByClientWithOptions(ctx context.Context, client *zk.Conn, options *storage_lock.StorageLockOptions) (*storage_lock.StorageLock, error) {
	factory, err := GetZookeeperLockFactoryByClient(ctx, client)
	if err != nil {
		return nil, err
	}
	return factory.CreateLockWithOptions(options)
}

func GetZookeeperLockFactoryByClient(ctx context.Context, client *zk.Conn) (*storage_lock_factory.StorageLockFactory[*zk.Conn], error) {
	if client == nil {
		return nil, fmt.Errorf("client can not nil")
	}
	return clientStorageLockFactoryBeanFactory.GetOrInit(ctx, client, func(ctx context.Context) (*storage_lock_factory.StorageLockFactory[*zk.Conn], error) {
		connectionManager := zookeeper_storage.NewZookeeperConnectionManagerFromClient(client)
		options := zookeeper_storage.NewZookeeperStorageOptions().SetConnectionManager(connectionManager)
		if tp := currentTimeProvider(); tp != nil {
			options.SetTimeProvider(tp)
		}
		storage, err := newZookeeperStorage(ctx, options)
		if err != nil {
			return nil, err
		}
		factory := storage_lock_factory.NewStorageLockFactory(storage, options.ConnectionManager)
		return factory, nil
	})
}

// GetZookeeperLockFactoryByClientWithStorageOptions 与 GetZookeeperLockFactoryByClient 相同，
// 可额外指定底层 ZookeeperStorage 的可选参数（TimeProvider、KeyPrefix 等）。
//
// 注意：工厂按 client 单例缓存，第一次初始化后这些参数不再生效；
// 想换时间源/KeyPrefix 请先 ShutdownAllFactories 再重建。
func GetZookeeperLockFactoryByClientWithStorageOptions(ctx context.Context, client *zk.Conn, options *zookeeper_storage.ZookeeperStorageOptions) (*storage_lock_factory.StorageLockFactory[*zk.Conn], error) {
	if client == nil {
		return nil, fmt.Errorf("client can not nil")
	}
	if options == nil {
		options = zookeeper_storage.NewZookeeperStorageOptions()
	}
	return clientStorageLockFactoryBeanFactory.GetOrInit(ctx, client, func(ctx context.Context) (*storage_lock_factory.StorageLockFactory[*zk.Conn], error) {
		options.SetConnectionManager(zookeeper_storage.NewZookeeperConnectionManagerFromClient(client))
		storage, err := newZookeeperStorage(ctx, options)
		if err != nil {
			return nil, err
		}
		return storage_lock_factory.NewStorageLockFactory[*zk.Conn](storage, options.ConnectionManager), nil
	})
}

// NewZookeeperLockByClientWithStorageOptions 从已有连接 + 底层存储选项 + 锁选项创建锁。
func NewZookeeperLockByClientWithStorageOptions(ctx context.Context, client *zk.Conn, lockId string, storageOptions *zookeeper_storage.ZookeeperStorageOptions, options *storage_lock.StorageLockOptions) (*storage_lock.StorageLock, error) {
	factory, err := GetZookeeperLockFactoryByClientWithStorageOptions(ctx, client, storageOptions)
	if err != nil {
		return nil, err
	}
	if options == nil {
		return factory.CreateLock(lockId)
	}
	return factory.CreateLockWithOptions(options)
}
