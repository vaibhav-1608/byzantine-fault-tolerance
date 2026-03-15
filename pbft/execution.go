package pbft

import (
	"fmt"
	"log"
	"sort"
	"strings"
	"time"
)



func (n *Node) executeTransaction(seqNum int, req ClientRequest) {
	

	if n.ExecutedLog[seqNum] {
		return
	}

	if req.RequestID != "" && n.ExecutedReqIDs[req.RequestID] {
		return
	}

	tx := req.Transaction
	var reply ClientReply

	switch tx.Type {
	case "balance":
		
		balance, err := n.DB.GetBalance(tx.Sender)
		if err != nil {
			reply = ClientReply{
				RequestID: req.RequestID,
				ClientID:  req.ClientID,
				View:      n.View,
				Success:   false,
				Message:   fmt.Sprintf("Failed to get balance: %v", err),
				Timestamp: req.Timestamp,
			}
		} else {
			reply = ClientReply{
				RequestID: req.RequestID,
				ClientID:  req.ClientID,
				View:      n.View,
				Success:   true,
				Balance:   balance,
				Timestamp: req.Timestamp,
			}
			log.Printf("[Node %d] Balance query: %s has %d units", n.ID, tx.Sender, balance)
		}

	case "transfer":
		

		senderBalance, err := n.DB.GetBalance(tx.Sender)
		if err != nil {
			reply = ClientReply{
				RequestID: req.RequestID,
				ClientID:  req.ClientID,
				View:      n.View,
				Success:   false,
				Message:   "Failed to get sender balance",
				Timestamp: req.Timestamp,
			}
			break
		}

		if senderBalance < tx.Amount {
			
			

			log.Printf("[Node %d] Insufficient balance: %s has %d, needs %d",
				n.ID, tx.Sender, senderBalance, tx.Amount)
			reply = ClientReply{
				RequestID: req.RequestID,
				ClientID:  req.ClientID,
				View:      n.View,
				Success:   false,
				Message:   fmt.Sprintf("Insufficient balance: have %d, need %d", senderBalance, tx.Amount),
				Timestamp: req.Timestamp,
			}
			break
		}

		receiverBalance, _ := n.DB.GetBalance(tx.Receiver)

		if err := n.DB.SetBalance(tx.Sender, senderBalance-tx.Amount); err != nil {
			reply = ClientReply{
				RequestID: req.RequestID,
				ClientID:  req.ClientID,
				View:      n.View,
				Success:   false,
				Message:   "Failed to update sender balance",
				Timestamp: req.Timestamp,
			}
			break
		}

		if err := n.DB.SetBalance(tx.Receiver, receiverBalance+tx.Amount); err != nil {
			
			n.DB.SetBalance(tx.Sender, senderBalance)
			reply = ClientReply{
				RequestID: req.RequestID,
				ClientID:  req.ClientID,
				View:      n.View,
				Success:   false,
				Message:   "Failed to update receiver balance",
				Timestamp: req.Timestamp,
			}
			break
		}

		
		log.Printf("[Node %d] Transfer executed: %s → %s (%d units)",
			n.ID, tx.Sender, tx.Receiver, tx.Amount)
		reply = ClientReply{
			RequestID: req.RequestID,
			ClientID:  req.ClientID,
			View:      n.View,
			Success:   true,
			Timestamp: req.Timestamp,
		}

	
	case TxTransactSavings:
		
		reply = n.executeTransactSavings(req, tx)

	case TxDepositChecking:
		
		reply = n.executeDepositChecking(req, tx)

	case TxWriteCheck:
		
		reply = n.executeWriteCheck(req, tx)

	case TxAmalgamate:
		
		reply = n.executeAmalgamate(req, tx)

	case TxSendPayment:
		
		reply = n.executeSendPayment(req, tx)

	default:
		log.Printf("[Node %d] Unknown transaction type: %s", n.ID, tx.Type)
		reply = ClientReply{
			RequestID: req.RequestID,
			ClientID:  req.ClientID,
			View:      n.View,
			Success:   false,
			Message:   "Unknown transaction type",
			Timestamp: req.Timestamp,
		}
	}

	if req.ClientID != "" {
		n.LastReplies[req.ClientID] = reply
	}

	if tx.Type == "balance" {
		if reply.Success {
			n.EventLog[seqNum] = append(n.EventLog[seqNum],
				fmt.Sprintf("n%d: executed request result={'balance': %d}", n.ID, reply.Balance))
		} else {
			n.EventLog[seqNum] = append(n.EventLog[seqNum],
				fmt.Sprintf("n%d: executed request result={'success': False, 'message': '%s'}", n.ID, reply.Message))
		}
	} else {
		if reply.Success {
			n.EventLog[seqNum] = append(n.EventLog[seqNum],
				fmt.Sprintf("n%d: executed request result={'success': True, 'message': 'Transfer successful'}", n.ID))
		} else {
			n.EventLog[seqNum] = append(n.EventLog[seqNum],
				fmt.Sprintf("n%d: executed request result={'success': False, 'message': '%s'}", n.ID, reply.Message))
		}
	}

	if n.IsLeader {

		if tx.Type == "balance" {
			if reply.Success {
				n.EventLog[seqNum] = append(n.EventLog[seqNum],
					fmt.Sprintf("n%d: sent REPLY to client %s result={'balance': %d}", n.ID, req.ClientID, reply.Balance))
			} else {
				n.EventLog[seqNum] = append(n.EventLog[seqNum],
					fmt.Sprintf("n%d: sent REPLY to client %s result={'success': False, 'message': '%s'}", n.ID, req.ClientID, reply.Message))
			}
		} else {
			if reply.Success {
				n.EventLog[seqNum] = append(n.EventLog[seqNum],
					fmt.Sprintf("n%d: sent REPLY to client %s result={'success': True, 'message': 'Transfer successful'}", n.ID, req.ClientID))
			} else {
				n.EventLog[seqNum] = append(n.EventLog[seqNum],
					fmt.Sprintf("n%d: sent REPLY to client %s result={'success': False, 'message': '%s'}", n.ID, req.ClientID, reply.Message))
			}
		}

		if replyChan, ok := n.PendingRequests[req.RequestID]; ok {
			select {
			case replyChan <- reply:
				
			default:
				
			}
			delete(n.PendingRequests, req.RequestID)
		}
	}

	

	
	n.ExecutedLog[seqNum] = true

	
	delete(n.SeqTimestamps, seqNum)

	

	n.LastHeartbeat = time.Now()

	if req.RequestID != "" {
		n.ExecutedReqIDs[req.RequestID] = true
	}
}

func (n *Node) getStatusInternal(seqNum int) Status {
	if n.ExecutedLog[seqNum] {
		return StatusExecuted
	}

	if _, ok := n.CommitLog[seqNum]; ok {
		return StatusCommitted
	}

	if prepares, ok := n.PrepareLog[seqNum]; ok {
		if len(prepares) >= n.QuorumSize() {
			return StatusPrepared
		}
	}

	if _, ok := n.PrePrepareLog[seqNum]; ok {
		return StatusPrePrepared
	}

	return StatusNone
}


func (n *Node) GetStatus(seqNum int) Status {
	n.mu.Lock()
	defer n.mu.Unlock()

	return n.getStatusInternal(seqNum)
}

func (n *Node) GetDatabase() (map[string]int, error) {
	return n.DB.GetDB()
}

func (n *Node) PrintMessageLog() {
	n.mu.Lock()
	defer n.mu.Unlock()

	
	fmt.Printf("\n================================================================================\n")
	fmt.Printf("NODE %d MESSAGE LOG\n", n.ID)

	leaderStatus := "No"
	if n.IsLeader {
		leaderStatus = "Yes"
	}

	byzantineStatus := "No"
	if n.IsByzantine {
		byzantineStatus = "Yes"
	}

	crashedStatus := "No"
	if n.Crashed {
		crashedStatus = "Yes"
	}

	fmt.Printf("View: %d | Leader: %s | Byzantine: %s | Crashed: %s\n",
		n.View, leaderStatus, byzantineStatus, crashedStatus)
	fmt.Printf("================================================================================\n\n")

	maxSeq := 0
	for seq := range n.PrePrepareLog {
		if seq > maxSeq {
			maxSeq = seq
		}
	}

	if maxSeq == 0 {
		fmt.Printf("No messages logged\n\n")
		return
	}

	
	for seq := 1; seq <= maxSeq; seq++ {
		pp, ok := n.PrePrepareLog[seq]
		if !ok {
			continue
		}

		fmt.Printf("--------------------------------------------------------------------------------\n")
		fmt.Printf("SEQUENCE %d\n", seq)
		fmt.Printf("--------------------------------------------------------------------------------\n")

		
		statusParts := []string{}
		if _, ok := n.PrePrepareLog[seq]; ok {
			statusParts = append(statusParts, "Pre-Prepared")
		}
		if len(n.PrepareLog[seq]) >= n.QuorumSize() {
			statusParts = append(statusParts, "Prepared")
		}
		if _, ok := n.CommitLog[seq]; ok {
			statusParts = append(statusParts, "Committed")
		}
		if n.ExecutedLog[seq] {
			statusParts = append(statusParts, "Executed")
		}

		if len(statusParts) > 0 {
			fmt.Printf("Status: %s\n", strings.Join(statusParts, ", "))
		} else {
			fmt.Printf("Status: No status\n")
		}

		fmt.Printf("View: %d\n", pp.View)
		fmt.Printf("Digest: %s\n", pp.Digest)
		fmt.Printf("\n")

		
		tx := pp.Request.Transaction
		fmt.Printf("Request Details:\n")
		fmt.Printf("  Client ID: %s\n", pp.Request.ClientID)

		if tx.Type == "balance" {
			fmt.Printf("  Type: Balance Query\n")
			fmt.Printf("  Account: %s\n", tx.Sender)
		} else {
			fmt.Printf("  Type: Transfer\n")
			fmt.Printf("  From: %s\n", tx.Sender)
			fmt.Printf("  To: %s\n", tx.Receiver)
			fmt.Printf("  Amount: %d\n", tx.Amount)
		}
		fmt.Printf("  Timestamp: %d\n", pp.Request.Timestamp)
		fmt.Printf("\n")

		
		leaderID := n.GetLeader(pp.View)
		fmt.Printf("Pre-Prepare: Received from n%d\n", leaderID)
		fmt.Printf("\n")

		
		ppFlag := "N"
		pFlag := "N"
		cFlag := "N"
		eFlag := "N"

		if _, ok := n.PrePrepareLog[seq]; ok {
			ppFlag = "Y"
		}
		if len(n.PrepareLog[seq]) >= n.QuorumSize() {
			pFlag = "Y"
		}
		if _, ok := n.CommitLog[seq]; ok {
			cFlag = "Y"
		}
		if n.ExecutedLog[seq] {
			eFlag = "Y"
		}

		fmt.Printf("Status Flags: PP=%s, P=%s, C=%s, E=%s\n", ppFlag, pFlag, cFlag, eFlag)
		fmt.Printf("\n")

		
		prepareCount := len(n.PrepareLog[seq])

		prepareNodes := []int{}
		for nodeID := range n.PrepareLog[seq] {
			prepareNodes = append(prepareNodes, nodeID)
		}
		sort.Ints(prepareNodes)

		fmt.Printf("Prepare Signers (%d):", prepareCount)
		if len(prepareNodes) > 0 {
			for i, nid := range prepareNodes {
				if i > 0 {
					fmt.Printf(",")
				}
				fmt.Printf(" n%d", nid)
			}
		} else {
			fmt.Printf(" none")
		}
		fmt.Printf("\n")

		
		if commit, ok := n.CommitLog[seq]; ok {
			commitNodes := []int{}
			for _, prep := range commit.PrepareProof {
				commitNodes = append(commitNodes, prep.NodeID)
			}
			sort.Ints(commitNodes)

			fmt.Printf("Commit Signers (%d):", len(commitNodes))
			for i, nid := range commitNodes {
				if i > 0 {
					fmt.Printf(",")
				}
				fmt.Printf(" n%d", nid)
			}
			fmt.Printf("\n")
		}

		fmt.Printf("\n")

		
		if n.ExecutedLog[seq] {
			fmt.Printf("Execution Result:\n")
			if reply, ok := n.LastReplies[pp.Request.ClientID]; ok {
				if reply.Success {
					if tx.Type == "balance" {
						fmt.Printf("  {\"balance\": %d}\n", reply.Balance)
					} else {
						fmt.Printf("  {\"message\": \"Transfer successful\", \"success\": true}\n")
					}
				} else {
					fmt.Printf("  {\"message\": \"%s\", \"success\": false}\n", reply.Message)
				}
			}
			fmt.Printf("\n")
		}

		if events, ok := n.EventLog[seq]; ok && len(events) > 0 {
			fmt.Printf("Events:\n")
			for _, event := range events {
				fmt.Printf("  - %s\n", event)
			}
			fmt.Printf("\n")
		}
	}

	fmt.Printf("================================================================================\n")
	fmt.Printf("END OF LOG\n")
	fmt.Printf("================================================================================\n\n")
}



func (n *Node) executeTransactSavings(req ClientRequest, tx Transaction) ClientReply {
	balance, err := n.DB.GetSavings(tx.Sender)
	if err != nil {
		return ClientReply{
			RequestID: req.RequestID,
			ClientID:  req.ClientID,
			View:      n.View,
			Success:   false,
			Message:   fmt.Sprintf("Failed to get savings: %v", err),
			Timestamp: req.Timestamp,
		}
	}

	newBalance := balance + tx.Amount
	if newBalance < 0 {
		log.Printf("[Node %d] Insufficient savings: %s has %d, needs %d",
			n.ID, tx.Sender, balance, -tx.Amount)
		return ClientReply{
			RequestID: req.RequestID,
			ClientID:  req.ClientID,
			View:      n.View,
			Success:   false,
			Message:   fmt.Sprintf("Insufficient savings: have %d, need %d", balance, -tx.Amount),
			Timestamp: req.Timestamp,
		}
	}

	if err := n.DB.SetSavings(tx.Sender, newBalance); err != nil {
		return ClientReply{
			RequestID: req.RequestID,
			ClientID:  req.ClientID,
			View:      n.View,
			Success:   false,
			Message:   "Failed to update savings",
			Timestamp: req.Timestamp,
		}
	}

	log.Printf("[Node %d] TransactSavings: %s %+d units (new balance: %d)",
		n.ID, tx.Sender, tx.Amount, newBalance)
	return ClientReply{
		RequestID: req.RequestID,
		ClientID:  req.ClientID,
		View:      n.View,
		Success:   true,
		Balance:   newBalance,
		Timestamp: req.Timestamp,
	}
}


func (n *Node) executeDepositChecking(req ClientRequest, tx Transaction) ClientReply {
	balance, err := n.DB.GetChecking(tx.Sender)
	if err != nil {
		return ClientReply{
			RequestID: req.RequestID,
			ClientID:  req.ClientID,
			View:      n.View,
			Success:   false,
			Message:   fmt.Sprintf("Failed to get checking: %v", err),
			Timestamp: req.Timestamp,
		}
	}

	newBalance := balance + tx.Amount
	if err := n.DB.SetChecking(tx.Sender, newBalance); err != nil {
		return ClientReply{
			RequestID: req.RequestID,
			ClientID:  req.ClientID,
			View:      n.View,
			Success:   false,
			Message:   "Failed to update checking",
			Timestamp: req.Timestamp,
		}
	}

	log.Printf("[Node %d] DepositChecking: %s +%d units (new balance: %d)",
		n.ID, tx.Sender, tx.Amount, newBalance)
	return ClientReply{
		RequestID: req.RequestID,
		ClientID:  req.ClientID,
		View:      n.View,
		Success:   true,
		Balance:   newBalance,
		Timestamp: req.Timestamp,
	}
}


func (n *Node) executeWriteCheck(req ClientRequest, tx Transaction) ClientReply {
	balance, err := n.DB.GetChecking(tx.Sender)
	if err != nil {
		return ClientReply{
			RequestID: req.RequestID,
			ClientID:  req.ClientID,
			View:      n.View,
			Success:   false,
			Message:   fmt.Sprintf("Failed to get checking: %v", err),
			Timestamp: req.Timestamp,
		}
	}

	if balance < tx.Amount {
		log.Printf("[Node %d] Insufficient checking: %s has %d, needs %d",
			n.ID, tx.Sender, balance, tx.Amount)
		return ClientReply{
			RequestID: req.RequestID,
			ClientID:  req.ClientID,
			View:      n.View,
			Success:   false,
			Message:   fmt.Sprintf("Insufficient checking: have %d, need %d", balance, tx.Amount),
			Timestamp: req.Timestamp,
		}
	}

	newBalance := balance - tx.Amount
	if err := n.DB.SetChecking(tx.Sender, newBalance); err != nil {
		return ClientReply{
			RequestID: req.RequestID,
			ClientID:  req.ClientID,
			View:      n.View,
			Success:   false,
			Message:   "Failed to update checking",
			Timestamp: req.Timestamp,
		}
	}

	log.Printf("[Node %d] WriteCheck: %s -%d units (new balance: %d)",
		n.ID, tx.Sender, tx.Amount, newBalance)
	return ClientReply{
		RequestID: req.RequestID,
		ClientID:  req.ClientID,
		View:      n.View,
		Success:   true,
		Balance:   newBalance,
		Timestamp: req.Timestamp,
	}
}


func (n *Node) executeAmalgamate(req ClientRequest, tx Transaction) ClientReply {
	savingsBalance, err := n.DB.GetSavings(tx.Sender)
	if err != nil {
		return ClientReply{
			RequestID: req.RequestID,
			ClientID:  req.ClientID,
			View:      n.View,
			Success:   false,
			Message:   fmt.Sprintf("Failed to get savings: %v", err),
			Timestamp: req.Timestamp,
		}
	}

	if savingsBalance < tx.Amount {
		log.Printf("[Node %d] Insufficient savings for amalgamate: %s has %d, needs %d",
			n.ID, tx.Sender, savingsBalance, tx.Amount)
		return ClientReply{
			RequestID: req.RequestID,
			ClientID:  req.ClientID,
			View:      n.View,
			Success:   false,
			Message:   fmt.Sprintf("Insufficient savings: have %d, need %d", savingsBalance, tx.Amount),
			Timestamp: req.Timestamp,
		}
	}

	checkingBalance, _ := n.DB.GetChecking(tx.Sender)

	
	if err := n.DB.SetSavings(tx.Sender, savingsBalance-tx.Amount); err != nil {
		return ClientReply{
			RequestID: req.RequestID,
			ClientID:  req.ClientID,
			View:      n.View,
			Success:   false,
			Message:   "Failed to update savings",
			Timestamp: req.Timestamp,
		}
	}

	
	if err := n.DB.SetChecking(tx.Sender, checkingBalance+tx.Amount); err != nil {
		
		n.DB.SetSavings(tx.Sender, savingsBalance)
		return ClientReply{
			RequestID: req.RequestID,
			ClientID:  req.ClientID,
			View:      n.View,
			Success:   false,
			Message:   "Failed to update checking",
			Timestamp: req.Timestamp,
		}
	}

	log.Printf("[Node %d] Amalgamate: %s transferred %d from savings to checking",
		n.ID, tx.Sender, tx.Amount)
	return ClientReply{
		RequestID: req.RequestID,
		ClientID:  req.ClientID,
		View:      n.View,
		Success:   true,
		Timestamp: req.Timestamp,
	}
}


func (n *Node) executeSendPayment(req ClientRequest, tx Transaction) ClientReply {
	senderBalance, err := n.DB.GetChecking(tx.Sender)
	if err != nil {
		return ClientReply{
			RequestID: req.RequestID,
			ClientID:  req.ClientID,
			View:      n.View,
			Success:   false,
			Message:   fmt.Sprintf("Failed to get sender checking: %v", err),
			Timestamp: req.Timestamp,
		}
	}

	if senderBalance < tx.Amount {
		log.Printf("[Node %d] Insufficient checking for payment: %s has %d, needs %d",
			n.ID, tx.Sender, senderBalance, tx.Amount)
		return ClientReply{
			RequestID: req.RequestID,
			ClientID:  req.ClientID,
			View:      n.View,
			Success:   false,
			Message:   fmt.Sprintf("Insufficient checking: have %d, need %d", senderBalance, tx.Amount),
			Timestamp: req.Timestamp,
		}
	}

	receiverBalance, _ := n.DB.GetChecking(tx.Receiver)

	
	if err := n.DB.SetChecking(tx.Sender, senderBalance-tx.Amount); err != nil {
		return ClientReply{
			RequestID: req.RequestID,
			ClientID:  req.ClientID,
			View:      n.View,
			Success:   false,
			Message:   "Failed to update sender checking",
			Timestamp: req.Timestamp,
		}
	}

	
	if err := n.DB.SetChecking(tx.Receiver, receiverBalance+tx.Amount); err != nil {
		
		n.DB.SetChecking(tx.Sender, senderBalance)
		return ClientReply{
			RequestID: req.RequestID,
			ClientID:  req.ClientID,
			View:      n.View,
			Success:   false,
			Message:   "Failed to update receiver checking",
			Timestamp: req.Timestamp,
		}
	}

	log.Printf("[Node %d] SendPayment: %s → %s (%d units)",
		n.ID, tx.Sender, tx.Receiver, tx.Amount)
	return ClientReply{
		RequestID: req.RequestID,
		ClientID:  req.ClientID,
		View:      n.View,
		Success:   true,
		Timestamp: req.Timestamp,
	}
}



func (n *Node) PrintViewLog() {
	n.mu.Lock()
	defer n.mu.Unlock()

	fmt.Printf("\n=== Node %d View Log (Crashed=%v, Byzantine=%v) ===\n",
		n.ID, n.Crashed, n.IsByzantine)
	fmt.Printf("Current View: %d\n", n.View)
	fmt.Printf("Is Leader: %v\n", n.IsLeader)
	fmt.Printf("\n")

	if len(n.NewViewLog) == 0 {
		fmt.Printf("(No view changes occurred)\n")
	} else {
		fmt.Printf("View Changes:\n")
		for i, nv := range n.NewViewLog {
			fmt.Printf("  View Change %d:\n", i+1)
			fmt.Printf("    New View: %d\n", nv.NewView)
			fmt.Printf("    VIEW-CHANGE Messages: %d\n", len(nv.ViewChangeProof))
			fmt.Printf("    Pre-Prepares for new view: %d\n", len(nv.PrePrepares))
		}
	}

	fmt.Printf("\n")
}
