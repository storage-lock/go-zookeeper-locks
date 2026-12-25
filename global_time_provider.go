package zookeeper_locks

import (
	"context"
	"errors"
	"sync"

	"github.com/go-zookeeper/zk"

	"github.com/storage-lock/go-storage"
	storage_lock_factory "github.com/storage-lock/go-storage-lock-factory"
)

// ZooKeeper 没有时间 API，go-zookeeper-storage 在未注入 TimeProvider 时会退回
// 本机时间。因此本包默认不注入任何时间源（nil），语义与 storage 自身保持一致：
// 单机、或节点间已完成时钟同步（统一 NTP）的部署可以直接使用。
//
// 跨机房、跨云、VM 时钟漂移明显的部署，应在首次创建工厂之前调用
// SetDefaultTimeProvider 注入外部时间源（如 github.com/storage-lock/go-ntp-time-provider），
// 否则「租约何时过期」的判定会受时钟偏差影响：时钟快的节点会过早抢占别人的锁，
// 时钟慢的节点会长时间占用已成墓碑的锁。ZK 自身的节点版本比较不受时钟影响，
// 但 Sweep/SweepStale（走 storage.GetTime）会。
//
// 注意工厂是按 client/hosts 单例缓存的，SetDefaultTimeProvider 只影响之后
// 新创建的工厂；已经创建过的工厂要先用 ShutdownAllFactories 关掉再重建。
var (
	defaultTimeProviderMu sync.RWMutex
	defaultTimeProvider   storage.TimeProvider
)

// currentTimeProvider 返回当前生效的默认时间源，并发安全。nil 表示沿用
// go-zookeeper-storage 的默认行为（本机时间）。
func currentTimeProvider() storage.TimeProvider {
	defaultTimeProviderMu.RLock()
	defer defaultTimeProviderMu.RUnlock()
	return defaultTimeProvider
}

// SetDefaultTimeProvider 替换本包创建工厂时注入的默认时间源。
// 传 nil 表示恢复默认（不注入，沿用 storage 的本机时间）。已经创建过的工厂不会
// 自动切换时间源，需要先 ShutdownAllFactories 再重新创建。
func SetDefaultTimeProvider(provider storage.TimeProvider) {
	defaultTimeProviderMu.Lock()
	defer defaultTimeProviderMu.Unlock()
	defaultTimeProvider = provider
}

// ShutdownAllFactories 关闭并清空本包缓存的所有锁工厂（client 与 hosts 两套缓存）。
//
// 用途：更换默认时间源（SetDefaultTimeProvider）、更换连接之后重建工厂。
//
// 只报告「真实存在的工厂」关闭时的错误：BeanFactory 会缓存初始化失败的 bean
// （Factory 为 nil，Err 为当初的初始化错误），这些历史错误与本次关闭无关。
func ShutdownAllFactories(ctx context.Context) error {
	var errs []error
	{
		live := map[*zk.Conn]struct{}{}
		clientStorageLockFactoryBeanFactory.VisitBeanMap(func(beanMap map[*zk.Conn]*storage_lock_factory.Bean[*zk.Conn]) {
			for key, bean := range beanMap {
				if bean.Factory != nil {
					live[key] = struct{}{}
				}
			}
		})
		for key, err := range clientStorageLockFactoryBeanFactory.ShutdownAll(ctx) {
			if err == nil {
				continue
			}
			if _, ok := live[key]; ok {
				errs = append(errs, err)
			}
		}
	}
	{
		live := map[string]struct{}{}
		hostsStorageLockFactoryBeanFactory.VisitBeanMap(func(beanMap map[string]*storage_lock_factory.Bean[*zk.Conn]) {
			for key, bean := range beanMap {
				if bean.Factory != nil {
					live[key] = struct{}{}
				}
			}
		})
		for key, err := range hostsStorageLockFactoryBeanFactory.ShutdownAll(ctx) {
			if err == nil {
				continue
			}
			if _, ok := live[key]; ok {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}
