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

/*
raft 包发送和接收的消息采用 eraftpb 包中定义的 Protocol Buffer 格式。

Raft 是一种协议，可让集群中的节点维护一个复制状态机。
状态机通过复制日志保持同步。
有关 Raft 的更多细节，请参阅 Diego Ongaro 和 John Ousterhout 撰写的
《In Search of an Understandable Consensus Algorithm》
（https://ramcloud.stanford.edu/raft.pdf）。

使用方法

raft 中的主要对象是 Node。你可以使用 raft.StartNode 从头启动一个 Node，
也可以使用 raft.RestartNode 从某个初始状态启动一个 Node。

从头启动一个节点：

	storage := raft.NewMemoryStorage()
	c := &Config{
	  ID:              0x01,
	  ElectionTick:    10,
	  HeartbeatTick:   1,
	  Storage:         storage,
	}
	n := raft.StartNode(c, []raft.Peer{{ID: 0x02}, {ID: 0x03}})

从先前的状态重启一个节点：

	storage := raft.NewMemoryStorage()

	// 从持久化的快照、状态和日志条目中
	// 恢复内存存储。
	storage.ApplySnapshot(snapshot)
	storage.SetHardState(state)
	storage.Append(entries)

	c := &Config{
	  ID:              0x01,
	  ElectionTick:    10,
	  HeartbeatTick:   1,
	  Storage:         storage,
	  MaxInflightMsgs: 256,
	}

	// 重启 raft 时无需提供其他节点的信息。
	// 存储中已经包含了这些信息。
	n := raft.RestartNode(c)

获得 Node 后，你需要履行以下职责：

首先，必须从 Node.Ready() 通道读取数据，并处理其中的更新。
除步骤 2 中注明的限制外，以下步骤可以并行执行。

1. 如果 HardState、Entries 和 Snapshot 不为空，则将它们写入持久化存储。
注意，写入 Index 为 i 的 Entry 时，必须丢弃此前已持久化的所有 Index >= i
的日志条目。

2. 将所有 Messages 发送给各自 To 字段指定的节点。必须先将最新的 HardState
持久化到磁盘，并写入之前所有 Ready 批次中的 Entries，才能发送消息
（同一批次中的日志条目正在持久化时，可以发送该批次的 Messages）。

注意：消息的序列化不是线程安全的；必须确保序列化期间没有新的日志条目被持久化。
最简单的做法是直接在 raft 的主循环中序列化消息。

3. 将 Snapshot（如果存在）和 CommittedEntries 应用到状态机。
如果某个已提交 Entry 的 Type 为 EntryType_EntryConfChange，
则调用 Node.ApplyConfChange()，将该配置变更应用到节点。
此时可以在调用 ApplyConfChange 前将 NodeId 字段设为零，以取消配置变更
（但无论是否取消，都必须调用 ApplyConfChange；取消决定必须仅依据状态机，
不能依据外部信息，例如观测到的节点健康状况）。

4. 调用 Node.Advance()，表示已准备好接收下一批更新。
这可以在步骤 1 完成后的任意时刻执行，但所有更新都必须按照 Ready 返回它们的顺序处理。

其次，必须通过 Storage 接口的某个实现提供对所有已持久化日志条目的访问。
可以使用提供的 MemoryStorage 类型（需要在重启时重新填充其状态），
也可以提供自己的基于磁盘的实现。

第三，从其他节点收到消息时，将其传递给 Node.Step：

	func recvRaftRPC(ctx context.Context, m eraftpb.Message) {
		n.Step(ctx, m)
	}

最后，需要定期调用 Node.Tick()（可以通过 time.Ticker 实现）。
Raft 有两个重要的超时：心跳超时和选举超时。
不过，在 raft 包内部，时间用抽象的“tick”表示。

完整的状态机处理循环大致如下：

	for {
	  select {
	  case <-s.Ticker:
	    n.Tick()
	  case rd := <-s.Node.Ready():
	    saveToStorage(rd.State, rd.Entries, rd.Snapshot)
	    send(rd.Messages)
	    if !raft.IsEmptySnap(rd.Snapshot) {
	      processSnapshot(rd.Snapshot)
	    }
	    for _, entry := range rd.CommittedEntries {
	      process(entry)
	      if entry.Type == eraftpb.EntryType_EntryConfChange {
	        var cc eraftpb.ConfChange
	        cc.Unmarshal(entry.Data)
	        s.Node.ApplyConfChange(cc)
	      }
	    }
	    s.Node.Advance()
	  case <-s.done:
	    return
	  }
	}

要从你的节点提出状态机变更提案，请将应用数据序列化为字节切片，然后调用：

	n.Propose(data)

如果提案被提交，data 将出现在类型为 eraftpb.EntryType_EntryNormal 的已提交条目中。
提出的命令不保证一定会被提交；超时后可能需要重新提出提案。

要在集群中添加或移除节点，请构造 ConfChange 结构体“cc”，然后调用：

	n.ProposeConfChange(cc)

配置变更提交后，将返回类型为 eraftpb.EntryType_EntryConfChange 的已提交条目。
必须通过以下方式将其应用到节点：

	var cc eraftpb.ConfChange
	cc.Unmarshal(data)
	n.ApplyConfChange(cc)

注意：一个 ID 在集群的整个生命周期中唯一标识一个节点。
即使旧节点已被移除，同一个 ID 也绝不能再次使用。
因此，IP 地址并不适合用作节点 ID，因为它们可能被重复使用。
节点 ID 必须非零。

实现说明

本实现与 Raft 最终版学位论文
（https://ramcloud.stanford.edu/~ongaro/thesis.pdf）保持一致，
但成员变更协议的实现与论文第 4 章的描述略有不同。
我们保留了每次只变更一个节点这一关键不变量，但在本实现中，
成员变更在其日志条目被应用时生效，而不是在条目被加入日志时生效
（因此，该条目按旧的成员配置提交，而不是按新的成员配置提交）。
由于新旧配置保证存在重叠，这种做法在安全性上是等价的。

为了避免通过匹配日志位置而尝试同时提交两个成员变更
（这并不安全，因为它们应有不同的法定人数要求），
只要领导者的日志中存在尚未提交的成员变更，我们就不允许提出新的成员变更提案。

当你尝试从仅有两个成员的集群中移除一个成员时，这种方法会带来一个问题：
如果其中一个成员在另一个成员收到配置变更条目的提交信息之前失效，
那么该成员就再也无法被移除，因为集群已无法继续推进。
因此，强烈建议每个集群使用三个或更多节点。

消息类型（MessageType）

raft 包使用 Protocol Buffer 格式（定义于 eraftpb 包）发送和接收消息。
各个状态（跟随者、候选者、领导者）分别实现了自己的“step”方法
（“stepFollower”、“stepCandidate”、“stepLeader”），
以根据给定的 eraftpb.Message 推进状态。
每一步的处理方式由 eraftpb.MessageType 决定。
注意，每一步都会先经过公共方法“Step”的检查；
该方法对节点和传入消息的任期进行安全检查，以防止过时的日志条目：

	“MessageType_MsgHup”用于选举。如果节点是跟随者或候选者，
	“raft”结构体中的“tick”函数会被设置为“tickElection”。
	如果跟随者或候选者在选举超时前没有收到任何心跳，
	它就会向自己的 Step 方法传入“MessageType_MsgHup”，
	并成为（或继续保持为）候选者，开始新一轮选举。

	“MessageType_MsgBeat”是一种内部消息类型，用来通知领导者发送
	“MessageType_MsgHeartbeat”类型的心跳。如果节点是领导者，
	“raft”结构体中的“tick”函数会被设置为“tickHeartbeat”，
	从而触发领导者定期向跟随者发送“MessageType_MsgHeartbeat”消息。

	“MessageType_MsgPropose”用于提议向日志条目中追加数据。
	这是一种将提案重定向给领导者的特殊类型。因此，send 方法会用
	HardState 中的任期覆盖 eraftpb.Message 的任期，以避免将本地任期
	附加到“MessageType_MsgPropose”上。当“MessageType_MsgPropose”
	被传入领导者的“Step”方法时，领导者先调用“appendEntry”方法
	向自己的日志追加条目，再调用“bcastAppend”方法将这些条目发送给其他节点。
	当该消息被传给候选者时，会被丢弃。当它被传给跟随者时，
	send 方法会将它存入跟随者的消息队列（msgs）。
	消息会连同发送者的 ID 一起保存，随后由 rafthttp 包转发给领导者。

	“MessageType_MsgAppend”包含要复制的日志条目。领导者调用 bcastAppend，
	后者调用 sendAppend，以“MessageType_MsgAppend”类型发送待复制的日志。
	当“MessageType_MsgAppend”被传入候选者的 Step 方法时，
	候选者会退回跟随者状态，因为这表明有一个有效的领导者正在发送该消息。
	候选者和跟随者使用“MessageType_MsgAppendResponse”类型的消息作出响应。

	“MessageType_MsgAppendResponse”是对日志复制请求
	（“MessageType_MsgAppend”）的响应。当“MessageType_MsgAppend”
	被传入候选者或跟随者的 Step 方法时，节点会调用“handleAppendEntries”
	方法作出响应，该方法将“MessageType_MsgAppendResponse”发送到 raft 消息队列。

	“MessageType_MsgRequestVote”用于在选举中请求投票。当节点是跟随者或
	候选者，且“MessageType_MsgHup”被传入其 Step 方法时，节点会调用
	“campaign”方法，竞选领导者。“campaign”方法被调用后，
	节点成为候选者，并向集群中的其他节点发送“MessageType_MsgRequestVote”
	以请求投票。当该消息被传入领导者或候选者的 Step 方法，且消息的 Term
	小于领导者或候选者的任期时，该请求会被拒绝
	（返回 Reject 为 true 的“MessageType_MsgRequestVoteResponse”）。
	如果领导者或候选者收到任期更大的“MessageType_MsgRequestVote”，
	就会退回跟随者状态。当该消息被传给跟随者时，只有满足以下条件，
	跟随者才会投票给发送者：发送者的最后任期大于 MessageType_MsgRequestVote
	的任期，或者两者任期相等且发送者的最后已提交索引大于或等于跟随者的。

	“MessageType_MsgRequestVoteResponse”包含对投票请求的响应。
	当该消息被传给候选者时，候选者会统计已获得的票数。
	如果票数超过半数（达到法定人数），它就成为领导者并调用“bcastAppend”。
	如果候选者收到多数拒绝票，就会退回跟随者状态。

	“MessageType_MsgSnapshot”用于请求安装快照。当节点刚成为领导者，
	或者领导者收到“MessageType_MsgPropose”消息时，它会调用“bcastAppend”
	方法，后者针对每个跟随者调用“sendAppend”。在“sendAppend”中，
	如果领导者无法获取任期或日志条目，就会发送“MessageType_MsgSnapshot”
	类型的消息来请求安装快照。

	“MessageType_MsgHeartbeat”用于由领导者发送心跳。
	当该消息被传给候选者，且消息的任期大于候选者的任期时，
	候选者会退回跟随者状态，并根据该心跳中的已提交索引更新自己的已提交索引。
	随后，它会将消息发送到自己的消息队列。
	当“MessageType_MsgHeartbeat”被传入跟随者的 Step 方法，且消息的任期
	大于跟随者的任期时，跟随者会用消息中的 ID 更新自己的 leaderID。

	“MessageType_MsgHeartbeatResponse”是对“MessageType_MsgHeartbeat”的响应。
	当该消息被传入领导者的 Step 方法时，领导者就能知道哪个跟随者作出了响应。
*/
package raft

import "fmt"

const Debug = true
const DebugElection = false
const DebugLog = false
const DebugSnap = false
const DebugRaw = false
const DebugTransLeader = false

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

func TransPrintf(format string, a ...interface{}) {
	if Debug && DebugTransLeader {
		fmt.Printf("\x1b[36m"+format+"\x1b[0m", a...)
	}
}
