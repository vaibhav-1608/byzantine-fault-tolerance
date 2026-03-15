package pbft

import (
	"fmt"
	"log"
	"time"
)

func (n *Node) HandleClientRequest(req ClientRequest) error {
	n.mu.Lock()

	if n.Crashed {
		n.mu.Unlock()
		return fmt.Errorf("node %d is crashed", n.ID)
	}

	if !n.IsLeader {
		n.mu.Unlock()
		return fmt.Errorf("node %d is not leader", n.ID)
	}

	for _, pp := range n.PrePrepareLog {
		if pp.Request.RequestID == req.RequestID {
			n.mu.Unlock()
			return nil 
		}
	}

	n.SeqNum++
	seqNum := n.SeqNum

	n.EventLog[seqNum] = append(n.EventLog[seqNum],
		fmt.Sprintf("n%d: accepted REQUEST from client %s ts=%d", n.ID, req.ClientID, req.Timestamp))

	digest, err := ComputeDigest(req)
	if err != nil {
		n.mu.Unlock()
		return fmt.Errorf("failed to compute digest: %v", err)
	}

	prePrepare := PrePrepareMsg{
		View:    n.View,
		SeqNum:  seqNum,
		Digest:  digest,
		Request: req,
	}

	if n.IsByzantine {
		prePrepare = n.applyByzantinePrePrepare(prePrepare)
	} else {

		prePrepare.Signature, err = SignMessage(prePrepare, n.PrivateKey)
		if err != nil {
			n.mu.Unlock()
			return fmt.Errorf("failed to sign pre-prepare: %v", err)
		}
	}

	n.PrePrepareLog[seqNum] = prePrepare

	n.EventLog[seqNum] = append(n.EventLog[seqNum],
		fmt.Sprintf("n%d: broadcast PRE-PREPARE to replicas", n.ID))

	n.SeqTimestamps[seqNum] = time.Now()

	replyChan := make(chan ClientReply, 1)
	n.PendingRequests[req.RequestID] = replyChan

	n.multicastPrepare(prePrepare.View, seqNum, digest)

	n.mu.Unlock()

	n.broadcastPrePrepare(prePrepare)

	return nil
}

func (n *Node) HandlePrePrepare(msg PrePrepareMsg) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.Crashed {
		return fmt.Errorf("node %d is crashed", n.ID)
	}

	leaderID := n.GetLeader(msg.View)
	leaderPubKey, ok := n.PublicKeys[leaderID]
	if !ok {
		return fmt.Errorf("don't have public key for leader %d", leaderID)
	}

	if !VerifyPrePrepareSignature(msg, leaderPubKey) {
		return fmt.Errorf("invalid signature")
	}

	if msg.View != n.View {
		return fmt.Errorf("view mismatch")
	}

	if msg.SeqNum <= 0 {
		return fmt.Errorf("invalid sequence number: %d", msg.SeqNum)
	}

	if existing, ok := n.PrePrepareLog[msg.SeqNum]; ok {

		if existing.View != msg.View {
			if existing.View < msg.View {
				

				n.PrePrepareLog[msg.SeqNum] = msg
				n.SeqTimestamps[msg.SeqNum] = time.Now()
				n.LastHeartbeat = time.Now()
				n.multicastPrepare(msg.View, msg.SeqNum, msg.Digest)
				return nil
			} else {
				
				return fmt.Errorf("pre-prepare from old view %d (current: %d)", msg.View, n.View)
			}
		}

		
		if existing.Digest != msg.Digest {
			
			
			
			go n.startViewChange()
			return fmt.Errorf("equivocation detected")
		}
		
		return nil
	}

	expectedDigest, err := ComputeDigest(msg.Request)
	if err != nil {
		return fmt.Errorf("failed to compute digest: %v", err)
	}
	if expectedDigest != msg.Digest {
		return fmt.Errorf("digest mismatch")
	}

	n.PrePrepareLog[msg.SeqNum] = msg

	n.EventLog[msg.SeqNum] = append(n.EventLog[msg.SeqNum],
		fmt.Sprintf("n%d: received PRE-PREPARE from n%d", n.ID, leaderID))

	n.SeqTimestamps[msg.SeqNum] = time.Now()

	n.LastHeartbeat = time.Now()

	n.multicastPrepare(msg.View, msg.SeqNum, msg.Digest)

	return nil
}

func (n *Node) HandlePrepare(msg PrepareMsg) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.Crashed {
		return fmt.Errorf("node %d is crashed", n.ID)
	}

	senderPubKey, ok := n.PublicKeys[msg.NodeID]
	if !ok {
		return fmt.Errorf("don't have public key for node %d", msg.NodeID)
	}

	if !VerifyPrepareSignature(msg, senderPubKey) {
		return fmt.Errorf("invalid signature")
	}

	if msg.View != n.View {
		return fmt.Errorf("view mismatch")
	}

	prePrepare, ok := n.PrePrepareLog[msg.SeqNum]
	if !ok {

		return fmt.Errorf("no pre-prepare for seq %d", msg.SeqNum)
	}

	if msg.Digest != prePrepare.Digest {
		

		conflictingCount := 0
		for _, prep := range n.PrepareLog[msg.SeqNum] {
			if prep.Digest == msg.Digest {
				conflictingCount++
			}
		}

		conflictingCount++

		
		if conflictingCount >= n.QuorumSize() {
			
			n.mu.Unlock() 
			go n.startViewChange()
			n.mu.Lock() 
			return fmt.Errorf("equivocation detected - minority view")
		}

		
		return fmt.Errorf("prepare digest mismatch - waiting for more evidence")
	}

	if n.PrepareLog[msg.SeqNum] == nil {
		n.PrepareLog[msg.SeqNum] = make(map[int]PrepareMsg)
	}
	n.PrepareLog[msg.SeqNum][msg.NodeID] = msg

	n.EventLog[msg.SeqNum] = append(n.EventLog[msg.SeqNum],
		fmt.Sprintf("n%d: collected PREPARE from n%d", n.ID, msg.NodeID))

	matchingPrepares := 0
	for _, prep := range n.PrepareLog[msg.SeqNum] {
		if prep.View == msg.View && prep.Digest == prePrepare.Digest {
			matchingPrepares++
		}
	}

	if matchingPrepares >= n.QuorumSize() && n.IsLeader {
		
		if !n.hasCommitted(msg.SeqNum) {

			n.EventLog[msg.SeqNum] = append(n.EventLog[msg.SeqNum],
				fmt.Sprintf("n%d: broadcast PREPARE certificate to replicas", n.ID))

			n.formAndBroadcastCommit(msg.SeqNum)
		}
	}

	return nil
}

func (n *Node) HandleCommit(msg CommitMsg) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.Crashed {
		return fmt.Errorf("node %d is crashed", n.ID)
	}

	if n.ExecutedLog[msg.SeqNum] {
		return nil 
	}

	
	
	

	if msg.View > n.View {
		return fmt.Errorf("commit from future view %d (local view %d)", msg.View, n.View)
	}

	if len(msg.PrepareProof) < n.QuorumSize() {
		return fmt.Errorf("insufficient prepares in proof: %d < %d",
			len(msg.PrepareProof), n.QuorumSize())
	}

	for _, prep := range msg.PrepareProof {

		prepPubKey, ok := n.PublicKeys[prep.NodeID]
		if !ok {
			return fmt.Errorf("don't have public key for node %d", prep.NodeID)
		}
		if !VerifyPrepareSignature(prep, prepPubKey) {
			return fmt.Errorf("invalid prepare signature from node %d", prep.NodeID)
		}

		if prep.View != msg.View || prep.SeqNum != msg.SeqNum || prep.Digest != msg.Digest {
			return fmt.Errorf("prepare doesn't match commit")
		}
	}

	prePrepare, ok := n.PrePrepareLog[msg.SeqNum]
	if !ok {
		return fmt.Errorf("no pre-prepare for seq %d", msg.SeqNum)
	}

	
	if msg.Digest != prePrepare.Digest {

		n.mu.Unlock()
		go n.startViewChange()
		n.mu.Lock()
		return fmt.Errorf("commit digest mismatch - equivocation detected")
	}

	n.CommitLog[msg.SeqNum] = msg

	leaderID := n.GetLeader(msg.View)
	n.EventLog[msg.SeqNum] = append(n.EventLog[msg.SeqNum],
		fmt.Sprintf("n%d: processed PREPARE certificate from n%d", n.ID, leaderID))
	n.EventLog[msg.SeqNum] = append(n.EventLog[msg.SeqNum],
		fmt.Sprintf("n%d: sent COMMIT to primary", n.ID))
	n.EventLog[msg.SeqNum] = append(n.EventLog[msg.SeqNum],
		fmt.Sprintf("n%d: processed COMMIT certificate from n%d", n.ID, leaderID))
	n.EventLog[msg.SeqNum] = append(n.EventLog[msg.SeqNum],
		fmt.Sprintf("n%d: broadcast COMMIT certificate to replicas", n.ID))

	n.tryExecutePendingSequences()

	return nil
}

func (n *Node) tryExecutePendingSequences() {

	lastExecuted := 0
	for seq := 1; seq <= 1000; seq++ { 
		if n.ExecutedLog[seq] {
			lastExecuted = seq
		} else {
			break 
		}
	}

	for seq := lastExecuted + 1; ; seq++ {

		commit, hasCommit := n.CommitLog[seq]
		if !hasCommit {

			break
		}

		if n.ExecutedLog[seq] {
			continue
		}

		prePrepare, ok := n.PrePrepareLog[seq]
		if !ok {

			break
		}

		if commit.Digest != prePrepare.Digest {

			break
		}

		n.executeTransaction(seq, prePrepare.Request)

	}
}

func (n *Node) multicastPrepare(view, seqNum int, digest string) {

	prepare := PrepareMsg{
		View:   view,
		SeqNum: seqNum,
		Digest: digest,
		NodeID: n.ID,
	}

	
	hasSignAttack := n.IsByzantine && n.HasAttack(AttackSign)

	if hasSignAttack {
		prepare.Signature = CorruptSignature()
	} else {
		sig, err := SignMessage(prepare, n.PrivateKey)
		if err != nil {
			log.Printf("[Node %d] Failed to sign prepare: %v", n.ID, err)
			return
		}
		prepare.Signature = sig
	}

	if n.PrepareLog[seqNum] == nil {
		n.PrepareLog[seqNum] = make(map[int]PrepareMsg)
	}

	if myPubKey, ok := n.PublicKeys[n.ID]; ok {
		if VerifyPrepareSignature(prepare, myPubKey) {

			n.PrepareLog[seqNum][n.ID] = prepare

			n.EventLog[seqNum] = append(n.EventLog[seqNum],
				fmt.Sprintf("n%d: sent PREPARE to primary", n.ID))
		} else {
			

		}
	}

	go n.broadcastPrepare(prepare)
}


func (n *Node) hasCommitted(seqNum int) bool {
	_, ok := n.CommitLog[seqNum]
	return ok
}

func (n *Node) formAndBroadcastCommit(seqNum int) {

	prePrepare, ok := n.PrePrepareLog[seqNum]
	if !ok {
		return
	}

	matchingPrepares := make([]PrepareMsg, 0, n.QuorumSize())
	for nodeID, prep := range n.PrepareLog[seqNum] {
		if prep.View == prePrepare.View && prep.Digest == prePrepare.Digest {
			matchingPrepares = append(matchingPrepares, prep)
		} else {

			delete(n.PrepareLog[seqNum], nodeID)
		}
	}

	if len(matchingPrepares) < n.QuorumSize() {
		return 
	}

	commit := CommitMsg{
		View:         n.View,
		SeqNum:       seqNum,
		Digest:       prePrepare.Digest,
		PrepareProof: matchingPrepares[:n.QuorumSize()],
	}

	hasSignAttack := n.IsByzantine && n.HasAttack(AttackSign)

	if hasSignAttack {
		commit.Signature = CorruptSignature()
	} else {
		sig, err := SignMessage(commit, n.PrivateKey)
		if err != nil {
			log.Printf("[Node %d] Failed to sign commit: %v", n.ID, err)
			return
		}
		commit.Signature = sig
	}

	n.CommitLog[seqNum] = commit

	n.tryExecutePendingSequences()

	go n.broadcastCommit(commit)
}
