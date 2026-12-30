package raftstore

import (
	"bytes"
	"fmt"
	"time"

	"github.com/Connor1996/badger"
	"github.com/Connor1996/badger/y"
	"github.com/golang/protobuf/proto"
	"github.com/pingcap-incubator/tinykv/kv/raftstore/meta"
	"github.com/pingcap-incubator/tinykv/kv/raftstore/runner"
	"github.com/pingcap-incubator/tinykv/kv/raftstore/snap"
	"github.com/pingcap-incubator/tinykv/kv/raftstore/util"
	"github.com/pingcap-incubator/tinykv/kv/util/engine_util"
	"github.com/pingcap-incubator/tinykv/kv/util/worker"
	"github.com/pingcap-incubator/tinykv/log"
	"github.com/pingcap-incubator/tinykv/proto/pkg/eraftpb"
	"github.com/pingcap-incubator/tinykv/proto/pkg/metapb"
	rspb "github.com/pingcap-incubator/tinykv/proto/pkg/raft_serverpb"
	"github.com/pingcap-incubator/tinykv/raft"
	"github.com/pingcap/errors"
)

type ApplySnapResult struct {
	// PrevRegion 是应用快照前的 Region。
	PrevRegion *metapb.Region
	Region     *metapb.Region
}

var _ raft.Storage = new(PeerStorage)

type PeerStorage struct {
	// 当前 Peer 所属的 Region 信息。
	region *metapb.Region
	// 当前 Peer 的 Raft 状态。
	raftState *rspb.RaftLocalState
	// 当前 Peer 的日志应用状态。
	applyState *rspb.RaftApplyState

	// 当前快照状态。
	snapState snap.SnapState
	// regionSched 用于向 Region worker 提交任务。
	regionSched chan<- worker.Task
	// 尝试生成快照的次数。
	snapTriedCnt int
	// Engines 包含 Raft 和 KV 两个 Badger 实例。
	Engines *engine_util.Engines
	// Tag 用于标识日志输出。
	Tag string
}

// NewPeerStorage 从存储引擎读取已持久化的 Raft 状态，并返回 PeerStorage。
func NewPeerStorage(engines *engine_util.Engines, region *metapb.Region, regionSched chan<- worker.Task, tag string) (*PeerStorage, error) {
	log.Debugf("%s creating storage for %s", tag, region.String())
	raftState, err := meta.InitRaftLocalState(engines.Raft, region)
	if err != nil {
		return nil, err
	}
	applyState, err := meta.InitApplyState(engines.Kv, region)
	if err != nil {
		return nil, err
	}
	if raftState.LastIndex < applyState.AppliedIndex {
		panic(fmt.Sprintf("%s unexpected raft log index: lastIndex %d < appliedIndex %d",
			tag, raftState.LastIndex, applyState.AppliedIndex))
	}
	return &PeerStorage{
		Engines:     engines,
		region:      region,
		Tag:         tag,
		raftState:   raftState,
		applyState:  applyState,
		regionSched: regionSched,
	}, nil
}

func (ps *PeerStorage) InitialState() (eraftpb.HardState, eraftpb.ConfState, error) {
	raftState := ps.raftState
	if raft.IsEmptyHardState(*raftState.HardState) {
		y.AssertTruef(!ps.isInitialized(),
			"peer for region %s is initialized but local state %+v has empty hard state",
			ps.region, ps.raftState)
		return eraftpb.HardState{}, eraftpb.ConfState{}, nil
	}
	return *raftState.HardState, util.ConfStateFromRegion(ps.region), nil
}

// 从当前 Regin 的 Raft 存储中, 按索引顺序读取 [low, high) 内的持久化日志.
func (ps *PeerStorage) Entries(low, high uint64) ([]eraftpb.Entry, error) {
	// 检查索引范围
	if err := ps.checkRange(low, high); err != nil || low == high {
		return nil, err
	}
	// 准备结果切片和预期索引
	buf := make([]eraftpb.Entry, 0, high-low)
	nextIndex := low
	// 为这次扫描建立事务和键边界
	txn := ps.Engines.Raft.NewTransaction(false)
	defer txn.Discard()
	// 当前 Region 的索引 low 对应的键
	startKey := meta.RaftLogKey(ps.region.Id, low)
	endKey := meta.RaftLogKey(ps.region.Id, high)
	iter := txn.NewIterator(badger.DefaultIteratorOptions)
	defer iter.Close()
	// Seek(): 定位到第一条键大于等于 startKey 的记录. 确认当前位置有效, 再用 Item() 取出记录.
	for iter.Seek(startKey); iter.Valid(); iter.Next() {
		item := iter.Item()
		if bytes.Compare(item.Key(), endKey) >= 0 {
			break
		}
		// 读出存储的字节
		val, err := item.Value()
		if err != nil {
			return nil, err
		}
		var entry eraftpb.Entry
		// 将这些字节解码成一条 Entry 并填入相应字段.
		if err = entry.Unmarshal(val); err != nil {
			return nil, err
		}
		// 日志索引可能不连续，或者对应的条目已被压缩清理。
		// 一旦等于或超过 endKey, 就立即 break.
		if entry.Index != nextIndex {
			break
		}
		nextIndex++
		buf = append(buf, entry)
	}
	// 读到预期数量的日志条目后，返回这些条目。
	if len(buf) == int(high-low) {
		return buf, nil
	}
	// 执行到这里说明读到的日志条目数量不足。
	return nil, raft.ErrUnavailable
}

func (ps *PeerStorage) Term(idx uint64) (uint64, error) {
	if idx == ps.truncatedIndex() {
		return ps.truncatedTerm(), nil
	}
	if err := ps.checkRange(idx, idx+1); err != nil {
		return 0, err
	}
	if ps.truncatedTerm() == ps.raftState.LastTerm || idx == ps.raftState.LastIndex {
		return ps.raftState.LastTerm, nil
	}
	var entry eraftpb.Entry
	if err := engine_util.GetMeta(ps.Engines.Raft, meta.RaftLogKey(ps.region.Id, idx), &entry); err != nil {
		return 0, err
	}
	return entry.Term, nil
}

func (ps *PeerStorage) LastIndex() (uint64, error) {
	return ps.raftState.LastIndex, nil
}

func (ps *PeerStorage) FirstIndex() (uint64, error) {
	return ps.truncatedIndex() + 1, nil
}

// 负责在 leader 需要给落后的 follower 发快照时, 异步地提供一份快照.
// 其本身不直接扫描数据, 而是把生成任务交给后台 region worker, 并用状态机管理 正在生成/结果已返回/重试 过程
func (ps *PeerStorage) Snapshot() (eraftpb.Snapshot, error) {
	var snapshot eraftpb.Snapshot
	// 若已有生成任务在跑: 非阻塞地收结果
	if ps.snapState.StateType == snap.SnapState_Generating {
		select {
		case s := <-ps.snapState.Receiver:
			if s != nil {
				snapshot = *s
			}
		default:
			// 还没生成好, 下次调用还会继续轮询同一个 channel, 不会重复下发任务
			return snapshot, raft.ErrSnapshotTemporarilyUnavailable
		}
		// 收到结果后把状态置回 Relax, 表示这一轮生成已经结束
		ps.snapState.StateType = snap.SnapState_Relax
		// 校验生成结果
		if snapshot.GetMetadata() != nil {
			// 有元数据说明快照本身生成了. 先将重试计数清零, 再调用 validateSnap 做有效性检查.
			ps.snapTriedCnt = 0
			if ps.validateSnap(&snapshot) {
				return snapshot, nil
			}
		} else {
			log.Warnf("%s failed to try generating snapshot, times: %d", ps.Tag, ps.snapTriedCnt)
		}
	}

	// 失败次数上限
	if ps.snapTriedCnt >= 5 {
		err := errors.Errorf("failed to get snapshot after %d times", ps.snapTriedCnt)
		ps.snapTriedCnt = 0
		return snapshot, err
	}

	// 发起新的生成任务
	log.Infof("%s requesting snapshot", ps.Tag)
	ps.snapTriedCnt++
	// 每次尝试都新建一个带缓冲 1 的 ch, 把 snapstate 更新为 生成中.
	ch := make(chan *eraftpb.Snapshot, 1)
	ps.snapState = snap.SnapState{
		StateType: snap.SnapState_Generating,
		Receiver:  ch,
	}
	// 提交快照生成任务。  向 region worker 中生成快照并应用快照.
	// 把 channel 作为 Notifier 随 RegionTaskGen 任务发给 region worker.
	ps.regionSched <- &runner.RegionTaskGen{
		RegionId: ps.region.GetId(),
		Notifier: ch,
	}
	return snapshot, raft.ErrSnapshotTemporarilyUnavailable
}

func (ps *PeerStorage) isInitialized() bool {
	return len(ps.region.Peers) > 0
}

func (ps *PeerStorage) Region() *metapb.Region {
	return ps.region
}

func (ps *PeerStorage) SetRegion(region *metapb.Region) {
	ps.region = region
}

func (ps *PeerStorage) checkRange(low, high uint64) error {
	if low > high {
		// 参数顺序错误
		return errors.Errorf("low %d is greater than high %d", low, high)
	} else if low <= ps.truncatedIndex() {
		// 请求从已被截断的返回开始
		return raft.ErrCompacted
	} else if high > ps.raftState.LastIndex+1 {
		// 上界越界错误.
		return errors.Errorf("entries' high %d is out of bound, lastIndex %d",
			high, ps.raftState.LastIndex)
	}
	return nil
}

func (ps *PeerStorage) truncatedIndex() uint64 {
	return ps.applyState.TruncatedState.Index
}

func (ps *PeerStorage) truncatedTerm() uint64 {
	return ps.applyState.TruncatedState.Term
}

func (ps *PeerStorage) AppliedIndex() uint64 {
	return ps.applyState.AppliedIndex
}

func (ps *PeerStorage) validateSnap(snap *eraftpb.Snapshot) bool {
	idx := snap.GetMetadata().GetIndex()
	if idx < ps.truncatedIndex() {
		log.Infof("%s snapshot is stale, generate again, snapIndex: %d, truncatedIndex: %d", ps.Tag, idx, ps.truncatedIndex())
		return false
	}
	var snapData rspb.RaftSnapshotData
	if err := proto.UnmarshalMerge(snap.GetData(), &snapData); err != nil {
		log.Errorf("%s failed to decode snapshot, it may be corrupted, err: %v", ps.Tag, err)
		return false
	}
	snapEpoch := snapData.GetRegion().GetRegionEpoch()
	latestEpoch := ps.region.GetRegionEpoch()
	if snapEpoch.GetConfVer() < latestEpoch.GetConfVer() {
		log.Infof("%s snapshot epoch is stale, snapEpoch: %s, latestEpoch: %s", ps.Tag, snapEpoch, latestEpoch)
		return false
	}
	return true
}

func (ps *PeerStorage) clearMeta(kvWB, raftWB *engine_util.WriteBatch) error {
	return ClearMeta(ps.Engines, kvWB, raftWB, ps.region.Id, ps.raftState.LastIndex)
}

// 删除新 Region 的键范围之外的所有数据。
func (ps *PeerStorage) clearExtraData(newRegion *metapb.Region) {
	oldStartKey, oldEndKey := ps.region.GetStartKey(), ps.region.GetEndKey()
	newStartKey, newEndKey := newRegion.GetStartKey(), newRegion.GetEndKey()
	if bytes.Compare(oldStartKey, newStartKey) < 0 {
		ps.clearRange(newRegion.Id, oldStartKey, newStartKey)
	}
	if bytes.Compare(newEndKey, oldEndKey) < 0 || (len(oldEndKey) == 0 && len(newEndKey) != 0) {
		ps.clearRange(newRegion.Id, newEndKey, oldEndKey)
	}
}

// ClearMeta 删除过期的 Raft 状态、日志应用状态、Region 状态和 Raft 日志条目。
func ClearMeta(engines *engine_util.Engines, kvWB, raftWB *engine_util.WriteBatch, regionID uint64, lastIndex uint64) error {
	start := time.Now()
	kvWB.DeleteMeta(meta.RegionStateKey(regionID))
	kvWB.DeleteMeta(meta.ApplyStateKey(regionID))

	firstIndex := lastIndex + 1
	beginLogKey := meta.RaftLogKey(regionID, 0)
	endLogKey := meta.RaftLogKey(regionID, firstIndex)
	err := engines.Raft.View(func(txn *badger.Txn) error {
		it := txn.NewIterator(badger.DefaultIteratorOptions)
		defer it.Close()
		it.Seek(beginLogKey)
		if it.Valid() && bytes.Compare(it.Item().Key(), endLogKey) < 0 {
			logIdx, err1 := meta.RaftLogIndex(it.Item().Key())
			if err1 != nil {
				return err1
			}
			firstIndex = logIdx
		}
		return nil
	})
	if err != nil {
		return err
	}
	for i := firstIndex; i <= lastIndex; i++ {
		raftWB.DeleteMeta(meta.RaftLogKey(regionID, i))
	}
	raftWB.DeleteMeta(meta.RaftStateKey(regionID))
	log.Infof(
		"[region %d] clear peer 1 meta key 1 apply key 1 raft key and %d raft logs, takes %v",
		regionID,
		lastIndex+1-firstIndex,
		time.Since(start),
	)
	return nil
}

// Append 将给定的条目追加到 Raft 日志并更新 ps.raftState，
// 同时删除以后不会提交的日志条目。
func (ps *PeerStorage) Append(entries []eraftpb.Entry, raftWB *engine_util.WriteBatch) error {
	// Your Code Here (2B).
	return nil
}

// ApplySnapshot 将给定的快照应用到当前 Peer。
func (ps *PeerStorage) ApplySnapshot(snapshot *eraftpb.Snapshot, kvWB *engine_util.WriteBatch, raftWB *engine_util.WriteBatch) (*ApplySnapResult, error) {
	log.Infof("%v begin to apply snapshot", ps.Tag)
	snapData := new(rspb.RaftSnapshotData)
	// 快照附带的 raftstore 层元数据信封，不是 KV 状态数据本身。KV 状态数据在单独的 SST 快照文件里
	if err := snapData.Unmarshal(snapshot.Data); err != nil {
		return nil, err
	}

	// Your Code Here (2C).
	applysnapresult := &ApplySnapResult{
		PrevRegion: ps.region,
	}

	// 同 raft 层, 判断是否保留后缀. 注: 此时已经有 pendingSnapshot
	term, _ := ps.Term(snapshot.Metadata.Index)
	if term != snapshot.Metadata.Term {
		// 后缀丢弃, 清空索引, stabled 回退则 Last* 也回退
		ps.raftState.LastIndex = snapshot.Metadata.Index
		ps.raftState.LastTerm = snapshot.Metadata.Term
	}

	if snapshot.Metadata.Index > ps.raftState.HardState.Commit {
		ps.raftState.HardState.Commit = snapshot.Metadata.Index
	}

	// 更新 PeerStorage 中的 raftState、applyState 等状态.
	// snapshot 可能是涵盖当前所有日志, 也能是只包含部分日志, 若后续日志已经持久化, 则不能直接赋值
	if snapshot.Metadata.Index > ps.raftState.LastIndex {
		ps.raftState.LastIndex = snapshot.Metadata.Index
		ps.raftState.LastTerm = snapshot.Metadata.Term
	}

	ps.applyState.AppliedIndex = snapshot.Metadata.Index

	ps.applyState.TruncatedState.Index = snapshot.Metadata.Index
	ps.applyState.TruncatedState.Term = snapshot.Metadata.Term

	// 通过 ps.regionSched 向 Region worker 提交 RegionTaskApply 任务.
	// sz := len(snapData.Data)
	done := make(chan bool)
	// fmt.Printf("snapdate.Data len = %d, data = %d\n", sz, len(snapshot.Data))
	SnapPrintf("发送 RegionTaskApply 任务\n")
	task := &runner.RegionTaskApply{
		RegionId: ps.region.Id,
		Notifier: done,
		SnapMeta: snapshot.Metadata,
		StartKey: ps.region.StartKey,
		EndKey:   ps.region.EndKey,
	}
	ps.regionSched <- task

	res := <-done // 阻塞等待完成.

	if !res {
		return nil, &util.ErrRegionNotFound{}
	}

	// 将上述状态持久化.  fix: 在任务执行完成后写入.
	// 写入 raftlocalstate 到 raft.
	key := meta.RaftStateKey(ps.region.Id)
	raftWB.SetMeta(key, ps.raftState)
	err := raftWB.WriteToDB(ps.Engines.Raft)
	if err != nil {
		return nil, err
	}

	// 将 applyState 写入 kvdb.  // P1-6: 避免在快照数据安装完成前持久化已应用状态
	key = meta.ApplyStateKey(ps.region.Id)
	kvWB.SetMeta(key, ps.applyState)
	err = kvWB.WriteToDB(ps.Engines.Kv)
	if err != nil {
		return nil, err
	}

	// 并调用 ps.clearMeta 和 ps.clearExtraData 清理过期数据。
	// ps.clearMeta(kvWB, raftWB)
	ClearMeta(ps.Engines, kvWB, raftWB, ps.region.Id, ps.applyState.TruncatedState.Index)
	ps.clearExtraData(snapData.Region)

	ps.region = snapData.Region
	applysnapresult.Region = ps.region

	SnapPrintf("RegionTaskApply 任务完成\n")

	return applysnapresult, nil
}

// 将内存中的状态保存到磁盘。
// 为了让后续的 Advance 正常处理同一个 ready，请勿在此函数中修改它。
func (ps *PeerStorage) SaveReadyState(ready *raft.Ready) (*ApplySnapResult, error) {
	// 可以在此函数中调用 `Append()` 和 `ApplySnapshot()`。
	// Your Code Here (2B/2C).
	// 只需要处理这一个函数
	applysnapresult := &ApplySnapResult{
		PrevRegion: ps.region,
	}
	// 查看 softstate 是否有更新.  可忽略, 先不管
	// if ready.SoftState != nil {
	// 	// 有更新, 修改
	// }

	var kvwb engine_util.WriteBatch
	var raftwb engine_util.WriteBatch // 后续还要使用

	// 查看 hardstate 是否有更新.
	// fix: 解决崩溃一致, committed 必须先于 applied 之前持久化
	if !(ready.HardState.Commit == 0 && ready.HardState.Term == 0 && ready.HardState.Vote == 0) {
		ps.raftState.HardState = &ready.HardState
	}

	// 处理 snapshot
	if len(ready.Snapshot.Data) > 0 {
		applysnapresult, err := ps.ApplySnapshot(&ready.Snapshot, &kvwb, &raftwb)
		if err != nil {
			return applysnapresult, err
		}
		SnapPrintf("applysnapshot over. ready.Entries len = %d\n", len(ready.Entries))
	}

	// 写入 Entry 到 badger
	for _, ety := range ready.Entries {
		key := meta.RaftLogKey(ps.region.Id, ety.Index)
		err := raftwb.SetMeta(key, &ety)
		if err != nil {
			return nil, err
		}
	}
	num := len(ready.Entries)
	if num != 0 {
		SnapPrintf("savereadystate: num = %d, 更新 raftlocalstate\n", num)
		lastety := ready.Entries[num-1] // panic: runtime error: index out of range [1] with length 1
		// 更新 raftlocalstate
		ps.raftState.LastIndex = lastety.Index
		ps.raftState.LastTerm = lastety.Term

		// 写入 raftlocalstate 到 raft
		key := meta.RaftStateKey(ps.region.Id)
		raftwb.SetMeta(key, ps.raftState)
	} else {
		// fix(P1): 确保没有新增日志时 HardState 也能持久化.
		// 没有 entry 时仅写入 raftlocalstate
		key := meta.RaftStateKey(ps.region.Id)
		raftwb.SetMeta(key, ps.raftState)
	}

	// 批量写入
	err := raftwb.WriteToDB(ps.Engines.Raft)
	if err != nil {
		return nil, err
	}

	applysnapresult.Region = ps.region
	return applysnapresult, nil
}

const Debug = true
const DebugElection = false
const DebugLog = false
const DebugSnap = false
const DebugRaw = false

func DEPrintf(format string, a ...interface{}) {
	if Debug && DebugElection {
		// log.Printf(format, a...)
		fmt.Printf("\x1b[31m"+format+"\x1b[0m", a...)
	}
}

func DLPrintf(format string, a ...interface{}) {
	if Debug && DebugLog {
		fmt.Printf("\x1b[36m"+format+"\x1b[0m", a...)
	}
}

func DRPrintf(format string, a ...interface{}) {
	if Debug && DebugRaw {
		fmt.Printf("\x1b[36m"+format+"\x1b[0m", a...)
	}
}

func SnapPrintf(format string, a ...interface{}) {
	if Debug && DebugSnap {
		fmt.Printf("\x1b[36m"+format+"\x1b[0m", a...)
	}
}

func (ps *PeerStorage) ClearData() {
	ps.clearRange(ps.region.GetId(), ps.region.GetStartKey(), ps.region.GetEndKey())
}

func (ps *PeerStorage) clearRange(regionID uint64, start, end []byte) {
	ps.regionSched <- &runner.RegionTaskDestroy{
		RegionId: regionID,
		StartKey: start,
		EndKey:   end,
	}
}
