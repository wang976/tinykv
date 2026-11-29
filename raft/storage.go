// Copyright 2015 The etcd Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package raft

import (
	"errors"
	"sync"

	"github.com/pingcap-incubator/tinykv/log"
	pb "github.com/pingcap-incubator/tinykv/proto/pkg/eraftpb"
)

// ErrCompacted 由 Storage.Entries 或 Compact 返回，表示请求的索引早于
// 最近一次快照的索引，因而不可用。
var ErrCompacted = errors.New("requested index is unavailable due to compaction")

// ErrSnapOutOfDate 由 Storage.CreateSnapshot 返回，表示请求的索引早于
// 现有快照的索引。
var ErrSnapOutOfDate = errors.New("requested index is older than the existing snapshot")

// ErrUnavailable 由 Storage 接口在所请求的日志条目不可用时返回。
var ErrUnavailable = errors.New("requested entry at index is unavailable")

// ErrSnapshotTemporarilyUnavailable 由 Storage 接口在所需快照暂时不可用时返回。
var ErrSnapshotTemporarilyUnavailable = errors.New("snapshot is temporarily unavailable")

// Storage 是一个接口，应用程序可以实现它，以便从存储中读取日志条目。
//
// 如果 Storage 的任何方法返回错误，Raft 实例将无法继续工作并拒绝参与选举。
// 此时由应用程序负责清理和恢复。
type Storage interface {
	// InitialState 返回已保存的 HardState 和 ConfState。
	InitialState() (pb.HardState, pb.ConfState, error)
	// Entries 返回索引范围 [lo, hi) 内的日志条目切片。
	// MaxSize 限制返回的日志条目的总大小，但只要有可返回的条目，
	// Entries 就至少返回一条。
	Entries(lo, hi uint64) ([]pb.Entry, error)
	// Term 返回索引 i 处日志条目的任期。i 必须在
	// [FirstIndex()-1, LastIndex()] 范围内。存储会保留 FirstIndex 前一条
	// 日志的任期以供匹配，即使这条日志的其余内容可能已不可用。
	Term(i uint64) (uint64, error)
	// LastIndex 返回最后一条日志的索引。
	LastIndex() (uint64, error)
	// FirstIndex 返回通过 Entries 读取日志时可请求的起始索引。
	// 更早的条目已纳入最新快照。如果存储中只有占位条目，则第一条日志不可用。
	FirstIndex() (uint64, error)
	// Snapshot 返回最新的快照。
	// 如果快照暂时不可用，应返回 ErrSnapshotTemporarilyUnavailable，
	// 让 Raft 状态机知道 Storage 需要一些时间准备快照，稍后再调用 Snapshot。
	Snapshot() (pb.Snapshot, error)
}

// MemoryStorage 使用内存中的数组实现 Storage 接口。
type MemoryStorage struct {
	// 互斥锁保护所有字段。MemoryStorage 的大多数方法在 Raft 的 goroutine 中运行，
	// Append() 则在应用程序的 goroutine 中运行。
	sync.Mutex

	hardState pb.HardState
	snapshot  pb.Snapshot
	// ents[i] 在 Raft 日志中的索引为 i + snapshot.Metadata.Index。
	ents []pb.Entry
}

// NewMemoryStorage 创建一个空的 MemoryStorage。
func NewMemoryStorage() *MemoryStorage {
	return &MemoryStorage{
		// 初始化时先放入一条任期为 0 的占位条目。
		ents:     make([]pb.Entry, 1),
		snapshot: pb.Snapshot{Metadata: &pb.SnapshotMetadata{ConfState: &pb.ConfState{}}},
	}
}

// InitialState 实现 Storage 接口中的同名方法。
func (ms *MemoryStorage) InitialState() (pb.HardState, pb.ConfState, error) {
	return ms.hardState, *ms.snapshot.Metadata.ConfState, nil
}

// SetHardState 保存当前的 HardState。
func (ms *MemoryStorage) SetHardState(st pb.HardState) error {
	ms.Lock()
	defer ms.Unlock()
	ms.hardState = st
	return nil
}

// Entries 实现 Storage 接口中的同名方法。
func (ms *MemoryStorage) Entries(lo, hi uint64) ([]pb.Entry, error) {
	ms.Lock()
	defer ms.Unlock()
	offset := ms.ents[0].Index
	if lo <= offset {
		return nil, ErrCompacted
	}
	if hi > ms.lastIndex()+1 {
		log.Panicf("entries' hi(%d) is out of bound lastindex(%d)", hi, ms.lastIndex())
	}

	ents := ms.ents[lo-offset : hi-offset]
	if len(ms.ents) == 1 && len(ents) != 0 {
		// 存储中只有占位条目。
		return nil, ErrUnavailable
	}
	return ents, nil
}

// Term 实现 Storage 接口中的同名方法。
func (ms *MemoryStorage) Term(i uint64) (uint64, error) {
	ms.Lock()
	defer ms.Unlock()
	offset := ms.ents[0].Index
	if i < offset {
		return 0, ErrCompacted
	}
	if int(i-offset) >= len(ms.ents) {
		return 0, ErrUnavailable
	}
	return ms.ents[i-offset].Term, nil
}

// LastIndex 实现 Storage 接口中的同名方法。
func (ms *MemoryStorage) LastIndex() (uint64, error) {
	ms.Lock()
	defer ms.Unlock()
	return ms.lastIndex(), nil
}

func (ms *MemoryStorage) lastIndex() uint64 {
	return ms.ents[0].Index + uint64(len(ms.ents)) - 1
}

// FirstIndex 实现 Storage 接口中的同名方法。
func (ms *MemoryStorage) FirstIndex() (uint64, error) {
	ms.Lock()
	defer ms.Unlock()
	return ms.firstIndex(), nil
}

func (ms *MemoryStorage) firstIndex() uint64 {
	return ms.ents[0].Index + 1
}

// Snapshot 实现 Storage 接口中的同名方法。
func (ms *MemoryStorage) Snapshot() (pb.Snapshot, error) {
	ms.Lock()
	defer ms.Unlock()
	return ms.snapshot, nil
}

// ApplySnapshot 用给定快照的内容覆盖当前存储的内容。
func (ms *MemoryStorage) ApplySnapshot(snap pb.Snapshot) error {
	ms.Lock()
	defer ms.Unlock()

	// 检查待应用的快照是否过旧。
	msIndex := ms.snapshot.Metadata.Index
	snapIndex := snap.Metadata.Index
	if msIndex >= snapIndex {
		return ErrSnapOutOfDate
	}

	ms.snapshot = snap
	ms.ents = []pb.Entry{{Term: snap.Metadata.Term, Index: snap.Metadata.Index}}
	return nil
}

// CreateSnapshot 创建一个可通过 Snapshot() 获取的快照，用于恢复该时点的状态。
// 如果自上次日志压缩以来发生过配置变更，必须传入最近一次 ApplyConfChange 的结果。
func (ms *MemoryStorage) CreateSnapshot(i uint64, cs *pb.ConfState, data []byte) (pb.Snapshot, error) {
	ms.Lock()
	defer ms.Unlock()
	if i <= ms.snapshot.Metadata.Index {
		return pb.Snapshot{}, ErrSnapOutOfDate
	}

	offset := ms.ents[0].Index
	if i > ms.lastIndex() {
		log.Panicf("snapshot %d is out of bound lastindex(%d)", i, ms.lastIndex())
	}

	ms.snapshot.Metadata.Index = i
	ms.snapshot.Metadata.Term = ms.ents[i-offset].Term
	if cs != nil {
		ms.snapshot.Metadata.ConfState = cs
	}
	ms.snapshot.Data = data
	return ms.snapshot, nil
}

// Compact 丢弃索引小于 compactIndex 的所有日志条目。
// 应用程序必须确保 compactIndex 不超过 raftLog.applied。
func (ms *MemoryStorage) Compact(compactIndex uint64) error {
	ms.Lock()
	defer ms.Unlock()
	offset := ms.ents[0].Index
	if compactIndex <= offset {
		return ErrCompacted
	}
	if compactIndex > ms.lastIndex() {
		log.Panicf("compact %d is out of bound lastindex(%d)", compactIndex, ms.lastIndex())
	}

	i := compactIndex - offset
	ents := make([]pb.Entry, 1, 1+uint64(len(ms.ents))-i)
	ents[0].Index = ms.ents[i].Index
	ents[0].Term = ms.ents[i].Term
	ents = append(ents, ms.ents[i+1:]...)
	ms.ents = ents
	return nil
}

// Append 将新的日志条目追加到存储中。
// TODO (xiangli): 确保日志条目的索引连续，并且满足
// entries[0].Index > ms.entries[0].Index
func (ms *MemoryStorage) Append(entries []pb.Entry) error {
	if len(entries) == 0 {
		return nil
	}

	ms.Lock()
	defer ms.Unlock()

	first := ms.firstIndex()
	last := entries[0].Index + uint64(len(entries)) - 1

	// 没有新条目时直接返回。
	if last < first {
		return nil
	}
	// 从待追加的条目中去掉已压缩的部分。
	if first > entries[0].Index {
		entries = entries[first-entries[0].Index:]
	}

	offset := entries[0].Index - ms.ents[0].Index
	switch {
	case uint64(len(ms.ents)) > offset:
		ms.ents = append([]pb.Entry{}, ms.ents[:offset]...)
		ms.ents = append(ms.ents, entries...)
	case uint64(len(ms.ents)) == offset:
		ms.ents = append(ms.ents, entries...)
	default:
		log.Panicf("missing log entry [last: %d, append at: %d]",
			ms.lastIndex(), entries[0].Index)
	}
	return nil
}
