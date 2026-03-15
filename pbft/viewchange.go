package pbft

import (
	"log"
	"time"
)












func (n *Node) StartViewChangeTimer() {
	
	
	
	timeout := 5 * time.Second

	n.mu.Lock()
	if n.ViewChangeTimer != nil {
		n.ViewChangeTimer.Stop()
	}

	n.ViewChangeTimer = time.AfterFunc(timeout, func() {
		n.onViewChangeTimeout()
	})
	n.mu.Unlock()
}

func (n *Node) ResetViewChangeTimer() {
	n.mu.Lock()
	defer n.mu.Unlock()

	
	
	

	if n.ViewChangeTimer != nil {
		n.ViewChangeTimer.Stop()
	}

	timeout := 5 * time.Second
	n.ViewChangeTimer = time.AfterFunc(timeout, func() {
		n.onViewChangeTimeout()
	})
}



func (n *Node) onViewChangeTimeout() {
	n.mu.Lock()

	if n.Crashed || n.TimerExpired {
		n.mu.Unlock()
		return
	}

	if n.View == 1 && len(n.SeqTimestamps) == 0 && len(n.PrePrepareLog) == 0 {

		timeSinceLastWork := time.Since(n.LastHeartbeat)
		if timeSinceLastWork < 10*time.Second {
			
			n.mu.Unlock()
			n.ResetViewChangeTimer()
			return
		}
		
		
		n.TimerExpired = true
		n.mu.Unlock()
		n.startViewChange()
		return
	}

	
	
	stuckThreshold := 5 * time.Second
	now := time.Now()
	hasStuckSequences := false

	for seqNum, timestamp := range n.SeqTimestamps {

		if !n.ExecutedLog[seqNum] {
			timeSinceReceived := now.Sub(timestamp)

			if timeSinceReceived >= stuckThreshold {
				
				hasStuckSequences = true
				break
			}
		}
	}

	if hasStuckSequences {
		n.TimerExpired = true
		n.mu.Unlock()
		n.startViewChange()
		return
	}

	
	if time.Since(n.LastHeartbeat) < 8*time.Second {
		
		n.mu.Unlock()
		n.ResetViewChangeTimer()
		return
	}

	if len(n.PendingRequests) == 0 {
		

		n.mu.Unlock()
		n.ResetViewChangeTimer()
		return
	}

	n.TimerExpired = true
	n.mu.Unlock()

	
	n.startViewChange()
}



func (n *Node) startViewChange() {
	n.mu.Lock()

	if n.Crashed {
		n.mu.Unlock()
		return
	}

	newView := n.View + 1

	if _, exists := n.ViewChangeLog[newView]; exists && n.InViewChange {
		
		newView = n.View + 2
	}

	

	preparedCerts := make(map[int]PreparedCert)
	for seqNum, prePrepare := range n.PrePrepareLog {

		if prepares, ok := n.PrepareLog[seqNum]; ok && len(prepares) >= 2*n.f() {

			prepareProof := make([]PrepareMsg, 0, 2*n.f())
			for _, prep := range prepares {
				prepareProof = append(prepareProof, prep)
				if len(prepareProof) >= 2*n.f() {
					break
				}
			}

			preparedCerts[seqNum] = PreparedCert{
				PrePrepare: prePrepare,
				Prepares:   prepareProof,
			}
		}
	}

	viewChangeMsg := ViewChangeMsg{
		NewView:       newView,
		LastStableSeq: 0, 
		PreparedCerts: preparedCerts,
		NodeID:        n.ID,
	}

	hasSignAttack := n.IsByzantine && n.HasAttack(AttackSign)

	if hasSignAttack {
		viewChangeMsg.Signature = CorruptSignature()
	} else {
		sig, err := SignMessage(viewChangeMsg, n.PrivateKey)
		if err != nil {
			log.Printf("[Node %d] Failed to sign view-change: %v", n.ID, err)
			n.mu.Unlock()
			return
		}
		viewChangeMsg.Signature = sig
	}

	if n.ViewChangeLog[newView] == nil {
		n.ViewChangeLog[newView] = make(map[int]ViewChangeMsg)
	}

	if myPubKey, ok := n.PublicKeys[n.ID]; ok {
		if VerifyViewChangeSignature(viewChangeMsg, myPubKey) {

			n.ViewChangeLog[newView][n.ID] = viewChangeMsg
		} else {
			

		}
	}

	

	

	wasInViewChange := n.InViewChange
	n.InViewChange = true

	if !wasInViewChange {
		n.IsLeader = false
	} else {
		
		n.IsLeader = (n.ID == n.GetLeader(n.View))
	}

	if n.NewViewTimer != nil {
		n.NewViewTimer.Stop()
	}

	

	n.NewViewTimer = time.AfterFunc(12*time.Second, func() {
		n.mu.Lock()

		if n.View >= newView {
			n.mu.Unlock()
			return
		}

		if !n.InViewChange {
			n.mu.Unlock()
			return
		}

		_, hasViewChangeLog := n.ViewChangeLog[newView]
		if hasViewChangeLog && !n.Crashed {
			n.mu.Unlock()
			
			n.startViewChange()
		} else {
			
			n.mu.Unlock()
		}
	})

	n.mu.Unlock()

	n.broadcastViewChange(viewChangeMsg)
}



func (n *Node) sendViewChangeForView(targetView int) {
	n.mu.Lock()

	preparedCerts := make(map[int]PreparedCert)
	for seqNum, prePrepare := range n.PrePrepareLog {
		if prepares, ok := n.PrepareLog[seqNum]; ok && len(prepares) >= 2*n.f() {
			prepareProof := make([]PrepareMsg, 0, 2*n.f())
			for _, prep := range prepares {
				prepareProof = append(prepareProof, prep)
				if len(prepareProof) >= 2*n.f() {
					break
				}
			}
			preparedCerts[seqNum] = PreparedCert{
				PrePrepare: prePrepare,
				Prepares:   prepareProof,
			}
		}
	}

	viewChangeMsg := ViewChangeMsg{
		NewView:       targetView,
		LastStableSeq: 0,
		PreparedCerts: preparedCerts,
		NodeID:        n.ID,
	}

	sig, err := SignMessage(viewChangeMsg, n.PrivateKey)
	if err != nil {
		log.Printf("[Node %d] Failed to sign view-change: %v", n.ID, err)
		n.mu.Unlock()
		return
	}
	viewChangeMsg.Signature = sig

	if n.ViewChangeLog[targetView] == nil {
		n.ViewChangeLog[targetView] = make(map[int]ViewChangeMsg)
	}

	if myPubKey, ok := n.PublicKeys[n.ID]; ok {
		if VerifyViewChangeSignature(viewChangeMsg, myPubKey) {
			n.ViewChangeLog[targetView][n.ID] = viewChangeMsg
		}
	}

	n.InViewChange = true
	n.IsLeader = false

	if n.NewViewTimer != nil {
		n.NewViewTimer.Stop()
	}

	

	n.NewViewTimer = time.AfterFunc(12*time.Second, func() {
		n.mu.Lock()

		if n.View >= targetView {
			n.mu.Unlock()
			return
		}

		if !n.InViewChange {
			n.mu.Unlock()
			return
		}

		_, hasViewChangeLog := n.ViewChangeLog[targetView]
		if hasViewChangeLog && !n.Crashed {
			n.mu.Unlock()
			
			n.startViewChange()
		} else {
			
			n.mu.Unlock()
		}
	})

	n.mu.Unlock()

	n.broadcastViewChange(viewChangeMsg)
}





func (n *Node) HandleViewChange(msg ViewChangeMsg) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.Crashed {
		return nil
	}

	senderPubKey, ok := n.PublicKeys[msg.NodeID]
	if !ok {
		return nil
	}

	if !VerifyViewChangeSignature(msg, senderPubKey) {
		return nil
	}

	if n.ViewChangeLog[msg.NewView] == nil {
		n.ViewChangeLog[msg.NewView] = make(map[int]ViewChangeMsg)
	}
	n.ViewChangeLog[msg.NewView][msg.NodeID] = msg
	vcCount := len(n.ViewChangeLog[msg.NewView])

	newLeaderID := n.GetLeader(msg.NewView)
	quorum := n.QuorumSize()

	
	if msg.NewView > n.View && newLeaderID != n.ID {
		return nil 
	}

	if newLeaderID != n.ID {
		return nil
	}

	if vcCount < quorum {
		return nil 
	}

	

	
	if n.View == msg.NewView && n.IsLeader && !n.InViewChange {
		return nil
	}

	n.formAndBroadcastNewView(msg.NewView)

	return nil
}

func (n *Node) formAndBroadcastNewView(newView int) {

	viewChangeProof := make([]ViewChangeMsg, 0, n.QuorumSize())
	for _, vc := range n.ViewChangeLog[newView] {
		viewChangeProof = append(viewChangeProof, vc)
		if len(viewChangeProof) >= n.QuorumSize() {
			break
		}
	}

	highestSeq := 0
	allPreparedCerts := make(map[int]PreparedCert)

	for _, vc := range viewChangeProof {
		for seqNum, cert := range vc.PreparedCerts {
			if seqNum > highestSeq {
				highestSeq = seqNum
			}
			
			if existing, ok := allPreparedCerts[seqNum]; !ok || cert.PrePrepare.View > existing.PrePrepare.View {
				allPreparedCerts[seqNum] = cert
			}
		}
	}

	
	newPrePrepares := make([]PrePrepareMsg, 0)
	for seqNum := 1; seqNum <= highestSeq; seqNum++ {
		if cert, ok := allPreparedCerts[seqNum]; ok {
			
			newPP := PrePrepareMsg{
				View:    newView,
				SeqNum:  seqNum,
				Digest:  cert.PrePrepare.Digest,
				Request: cert.PrePrepare.Request,
			}

			sig, _ := SignMessage(newPP, n.PrivateKey)
			newPP.Signature = sig

			newPrePrepares = append(newPrePrepares, newPP)
		}
	}

	newViewMsg := NewViewMsg{
		NewView:         newView,
		ViewChangeProof: viewChangeProof,
		PrePrepares:     newPrePrepares,
	}

	hasSignAttack := n.IsByzantine && n.HasAttack(AttackSign)

	if hasSignAttack {
		newViewMsg.Signature = CorruptSignature()
	} else {
		sig, err := SignMessage(newViewMsg, n.PrivateKey)
		if err != nil {
			log.Printf("[Node %d] Failed to sign new-view: %v", n.ID, err)
			return
		}
		newViewMsg.Signature = sig
	}

	n.NewViewLog = append(n.NewViewLog, newViewMsg)

	if n.NewViewTimer != nil {
		n.NewViewTimer.Stop()
		n.NewViewTimer = nil
	}

	
	n.View = newView
	n.IsLeader = true
	n.TimerExpired = false
	n.InViewChange = false 
	n.SeqNum = highestSeq  

	for _, pp := range newPrePrepares {
		n.PrePrepareLog[pp.SeqNum] = pp
	}

	n.broadcastNewView(newViewMsg)
}

func (n *Node) HandleNewView(msg NewViewMsg) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.Crashed {
		return nil
	}

	
	if msg.NewView < n.View {
		return nil
	}

	
	if msg.NewView == n.View && !n.InViewChange {
		return nil
	}

	newLeaderID := n.GetLeader(msg.NewView)
	leaderPubKey, ok := n.PublicKeys[newLeaderID]
	if !ok {
		return nil
	}

	if !VerifyNewViewSignature(msg, leaderPubKey) {
		return nil
	}

	if len(msg.ViewChangeProof) < n.QuorumSize() {
		return nil
	}

	for _, vc := range msg.ViewChangeProof {
		vcPubKey, ok := n.PublicKeys[vc.NodeID]
		if !ok {
			return nil
		}
		if !VerifyViewChangeSignature(vc, vcPubKey) {
			return nil
		}
	}

	if n.NewViewTimer != nil {
		n.NewViewTimer.Stop()
		n.NewViewTimer = nil
	}

	n.View = msg.NewView
	n.IsLeader = (n.ID == newLeaderID)
	n.TimerExpired = false
	n.InViewChange = false 
	n.LastHeartbeat = time.Now()

	

	for v := range n.ViewChangeLog {
		if v <= msg.NewView {
			delete(n.ViewChangeLog, v)
		}
	}

	n.NewViewLog = append(n.NewViewLog, msg)

	for seq, pp := range n.PrePrepareLog {
		if pp.View < msg.NewView {
			
			if _, hasCommit := n.CommitLog[seq]; !hasCommit {
				

				delete(n.PrePrepareLog, seq)
				delete(n.PrepareLog, seq)
				delete(n.SeqTimestamps, seq)
			}
		}
	}

	highestSeq := 0
	now := time.Now()
	for _, pp := range msg.PrePrepares {
		n.PrePrepareLog[pp.SeqNum] = pp
		n.SeqTimestamps[pp.SeqNum] = now
		if pp.SeqNum > highestSeq {
			highestSeq = pp.SeqNum
		}

		
		n.multicastPrepare(pp.View, pp.SeqNum, pp.Digest)
	}

	
	if highestSeq > n.SeqNum {
		n.SeqNum = highestSeq
	}

	if n.ViewChangeTimer != nil {
		n.ViewChangeTimer.Stop()
	}
	timeout := 5 * time.Second
	n.ViewChangeTimer = time.AfterFunc(timeout, func() {
		n.onViewChangeTimeout()
	})

	return nil
}

func (n *Node) broadcastViewChange(msg ViewChangeMsg) {
	n.mu.Lock()
	nodeAddrs := make([]string, len(n.NodeAddrs))
	copy(nodeAddrs, n.NodeAddrs)
	n.mu.Unlock()

	for i, addr := range nodeAddrs {
		nodeID := i + 1
		go n.sendViewChange(nodeID, addr, msg)
	}
}

func (n *Node) broadcastNewView(msg NewViewMsg) {
	nodeAddrs := make([]string, len(n.NodeAddrs))
	copy(nodeAddrs, n.NodeAddrs)
	nodeID := n.ID

	
	for i, addr := range nodeAddrs {
		targetID := i + 1
		
		if targetID == nodeID {
			continue
		}
		go func(tid int, taddr string) {
			n.sendNewView(tid, taddr, msg)
		}(targetID, addr)
	}
}
