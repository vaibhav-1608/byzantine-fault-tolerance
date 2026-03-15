package pbft

import (
	"fmt"
	"log"
	"net/rpc"
	"time"
)

func (n *Node) broadcastPrePrepare(msg PrePrepareMsg) {
	n.mu.Lock()

	if n.IsByzantine && n.HasAttack(AttackTiming) {
		attack := n.GetAttack(AttackTiming)
		if attack != nil && attack.Delay > 0 {
			delay := time.Duration(attack.Delay) * time.Millisecond
			n.mu.Unlock()
			time.Sleep(delay)
			n.mu.Lock()
		}
	}

	hasDark := n.IsByzantine && n.HasAttack(AttackDark)
	darkAttack := n.GetAttack(AttackDark)
	hasEquiv := n.IsByzantine && n.HasAttack(AttackEquivocation)
	equivAttack := n.GetAttack(AttackEquivocation)

	var conflictingMsg PrePrepareMsg
	if hasEquiv && equivAttack != nil {
		conflictingMsg = n.createConflictingPrePrepare(msg)
		
		
		
	}

	nodeAddrs := make([]string, len(n.NodeAddrs))
	copy(nodeAddrs, n.NodeAddrs)
	n.mu.Unlock()

	
	for i, addr := range nodeAddrs {
		nodeID := i + 1 

		
		if hasDark && darkAttack != nil {
			skip := false
			for _, target := range darkAttack.Targets {
				if nodeID == target {
					skip = true
					break
				}
			}
			if skip {
				continue
			}
		}

		
		msgToSend := msg
		if hasEquiv && equivAttack != nil {
			for _, target := range equivAttack.Targets {
				if nodeID == target {
					
					msgToSend = conflictingMsg
					break
				}
			}
		}

		
		go n.sendPrePrepare(nodeID, addr, msgToSend)
	}
}

func (n *Node) broadcastPrepare(msg PrepareMsg) {
	n.mu.Lock()
	nodeAddrs := make([]string, len(n.NodeAddrs))
	copy(nodeAddrs, n.NodeAddrs)
	n.mu.Unlock()

	for i, addr := range nodeAddrs {
		nodeID := i + 1
		go n.sendPrepare(nodeID, addr, msg)
	}
}

func (n *Node) broadcastCommit(msg CommitMsg) {
	n.mu.Lock()
	nodeAddrs := make([]string, len(n.NodeAddrs))
	copy(nodeAddrs, n.NodeAddrs)
	n.mu.Unlock()

	for i, addr := range nodeAddrs {
		nodeID := i + 1
		go n.sendCommit(nodeID, addr, msg)
	}
}




func (n *Node) sendPrePrepare(nodeID int, addr string, msg PrePrepareMsg) {
	client, err := rpc.DialHTTP("tcp", addr)
	if err != nil {
		return
	}
	defer client.Close()

	var reply bool
	method := fmt.Sprintf("Node%d.HandlePrePrepare", nodeID)
	err = client.Call(method, &msg, &reply)
}


func (n *Node) sendPrepare(nodeID int, addr string, msg PrepareMsg) {
	client, err := rpc.DialHTTP("tcp", addr)
	if err != nil {
		
		return
	}
	defer client.Close()

	var reply bool
	method := fmt.Sprintf("Node%d.HandlePrepare", nodeID)
	err = client.Call(method, &msg, &reply)
	if err != nil {
		
	}
}


func (n *Node) sendCommit(nodeID int, addr string, msg CommitMsg) {
	client, err := rpc.DialHTTP("tcp", addr)
	if err != nil {
		return
	}
	defer client.Close()

	var reply bool
	method := fmt.Sprintf("Node%d.HandleCommit", nodeID)
	err = client.Call(method, &msg, &reply)
	if err != nil {
		
	}
}

func (n *Node) applyByzantinePrePrepare(msg PrePrepareMsg) PrePrepareMsg {

	if n.HasAttack(AttackSign) {
		msg.Signature = CorruptSignature()
		return msg
	}

	
	sig, err := SignMessage(msg, n.PrivateKey)
	if err != nil {
		log.Printf("[Node %d] Failed to sign pre-prepare: %v", n.ID, err)
		return msg
	}
	msg.Signature = sig

	return msg
}

func (n *Node) createConflictingPrePrepare(original PrePrepareMsg) PrePrepareMsg {

	nextSeqNum := original.SeqNum + 1

	digest, _ := ComputeDigest(original.Request)

	conflicting := PrePrepareMsg{
		View:    original.View,
		SeqNum:  nextSeqNum,      
		Digest:  digest,           
		Request: original.Request, 
	}

	sig, _ := SignMessage(conflicting, n.PrivateKey)
	conflicting.Signature = sig

	return conflicting
}




func (n *Node) sendViewChange(nodeID int, addr string, msg ViewChangeMsg) {
	client, err := rpc.DialHTTP("tcp", addr)
	if err != nil {
		return
	}
	defer client.Close()

	var reply bool
	method := fmt.Sprintf("Node%d.HandleViewChange", nodeID)
	err = client.Call(method, &msg, &reply)
	if err != nil {
		
	}
}


func (n *Node) sendNewView(nodeID int, addr string, msg NewViewMsg) {
	client, err := rpc.DialHTTP("tcp", addr)
	if err != nil {
		return
	}
	defer client.Close()

	var reply bool
	method := fmt.Sprintf("Node%d.HandleNewView", nodeID)
	client.Call(method, &msg, &reply)
	
}
