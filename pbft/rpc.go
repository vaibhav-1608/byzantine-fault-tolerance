package pbft

import (
	"fmt"
	"log"
	"time"
)





type NodeRPC struct {
	Node *Node
}

func (nr *NodeRPC) HandlePrePrepare(args *PrePrepareMsg, reply *bool) error {

	nr.Node.mu.Lock()
	crashed := nr.Node.Crashed
	nr.Node.mu.Unlock()

	if crashed {
		return fmt.Errorf("node %d is crashed", nr.Node.ID)
	}

	
	err := nr.Node.HandlePrePrepare(*args)
	*reply = (err == nil)
	return nil 
}



func (nr *NodeRPC) HandlePrepare(args *PrepareMsg, reply *bool) error {
	nr.Node.mu.Lock()
	crashed := nr.Node.Crashed
	nr.Node.mu.Unlock()

	if crashed {
		return fmt.Errorf("node %d is crashed", nr.Node.ID)
	}

	err := nr.Node.HandlePrepare(*args)
	*reply = (err == nil)
	return nil
}



func (nr *NodeRPC) HandleCommit(args *CommitMsg, reply *bool) error {
	nr.Node.mu.Lock()
	crashed := nr.Node.Crashed
	nr.Node.mu.Unlock()

	if crashed {
		return fmt.Errorf("node %d is crashed", nr.Node.ID)
	}

	err := nr.Node.HandleCommit(*args)
	*reply = (err == nil)
	return nil
}



func (nr *NodeRPC) HandleClientRequest(args *ClientRequest, reply *ClientReply) error {
	nr.Node.mu.Lock()

	if nr.Node.Crashed {
		nr.Node.mu.Unlock()
		return fmt.Errorf("node %d is crashed", nr.Node.ID)
	}

	if lastReply, seen := nr.Node.LastReplies[args.ClientID]; seen {
		if args.Timestamp <= lastReply.Timestamp {
			*reply = lastReply
			nr.Node.mu.Unlock()
			return nil
		}
	}

	isLeader := nr.Node.IsLeader
	view := nr.Node.View
	nr.Node.mu.Unlock()

	if !isLeader {
		
		leaderID := nr.Node.GetLeader(view)
		return fmt.Errorf("not leader, try node %d (leader of view %d)", leaderID, view)
	}

	
	err := nr.Node.HandleClientRequest(*args)
	if err != nil {
		return err
	}

	nr.Node.mu.Lock()
	replyChan, ok := nr.Node.PendingRequests[args.RequestID]
	nr.Node.mu.Unlock()

	if !ok {
		return fmt.Errorf("request not found in pending")
	}

	select {
	case result := <-replyChan:
		*reply = result
		return nil
	case <-time.After(8 * time.Second):
		

		nr.Node.mu.Lock()
		delete(nr.Node.PendingRequests, args.RequestID)
		nr.Node.mu.Unlock()
		return fmt.Errorf("timeout waiting for execution")
	}
}



func (nr *NodeRPC) HandleBalanceQuery(args *ClientRequest, reply *ClientReply) error {
	nr.Node.mu.Lock()

	if nr.Node.Crashed {
		nr.Node.mu.Unlock()
		return fmt.Errorf("node %d is crashed", nr.Node.ID)
	}

	if lastReply, seen := nr.Node.LastReplies[args.ClientID]; seen {
		if args.Timestamp <= lastReply.Timestamp {
			*reply = lastReply
			nr.Node.mu.Unlock()
			return nil
		}
	}

	view := nr.Node.View
	nr.Node.mu.Unlock()

	
	tx := args.Transaction
	balance, err := nr.Node.DB.GetBalance(tx.Sender)

	if err != nil {
		*reply = ClientReply{
			RequestID: args.RequestID,
			ClientID:  args.ClientID,
			View:      view,
			Success:   false,
			Message:   fmt.Sprintf("Failed to get balance: %v", err),
			Timestamp: args.Timestamp,
		}
	} else {
		*reply = ClientReply{
			RequestID: args.RequestID,
			ClientID:  args.ClientID,
			View:      view,
			Success:   true,
			Balance:   balance,
			Timestamp: args.Timestamp,
		}
	}

	nr.Node.mu.Lock()
	nr.Node.LastReplies[args.ClientID] = *reply
	nr.Node.mu.Unlock()

	return nil
}



func (nr *NodeRPC) PrintDB(args *struct{}, reply *map[string]int) error {
	

	balances, err := nr.Node.GetDatabase()
	if err != nil {
		return err
	}

	*reply = balances
	return nil
}

func (nr *NodeRPC) PrintLog(args *struct{}, reply *struct{}) error {
	
	nr.Node.PrintMessageLog()
	return nil
}

func (nr *NodeRPC) PrintStatus(args *PrintStatusArgs, reply *struct{}) error {
	

	status := nr.Node.GetStatus(args.SeqNum)

	nr.Node.mu.Lock()
	crashed := nr.Node.Crashed
	byzantine := nr.Node.IsByzantine
	nr.Node.mu.Unlock()

	fmt.Printf("Node %d (Crashed=%v, Byzantine=%v), Seq %d: %s\n",
		nr.Node.ID, crashed, byzantine, args.SeqNum, status)

	return nil
}

func (nr *NodeRPC) PrintView(args *struct{}, reply *struct{}) error {
	
	nr.Node.PrintViewLog()
	return nil
}



func (nr *NodeRPC) GetStatus(args *struct{}, reply *NodeStatus) error {
	nr.Node.mu.Lock()
	defer nr.Node.mu.Unlock()

	*reply = NodeStatus{
		ID:        nr.Node.ID,
		View:      nr.Node.View,
		IsLeader:  nr.Node.IsLeader,
		Crashed:   nr.Node.Crashed,
		Byzantine: nr.Node.IsByzantine,
	}

	return nil
}



func (nr *NodeRPC) Kill(args *struct{}, reply *struct{}) error {
	nr.Node.mu.Lock()
	defer nr.Node.mu.Unlock()

	if !nr.Node.Crashed {
		log.Printf("[Node %d] KILLED - simulating crash", nr.Node.ID)
		nr.Node.Crashed = true
	}

	return nil
}



func (nr *NodeRPC) Recover(args *struct{}, reply *struct{}) error {
	nr.Node.mu.Lock()
	defer nr.Node.mu.Unlock()

	if nr.Node.Crashed {
		log.Printf("[Node %d] RECOVERED from crash", nr.Node.ID)
		nr.Node.Crashed = false
	}

	return nil
}



func (nr *NodeRPC) Flush(args *struct{}, reply *struct{}) error {
	log.Printf("[Node %d] FLUSHING state for new test set", nr.Node.ID)
	return nr.Node.FlushState()
}



func (nr *NodeRPC) ConfigureByzantine(args *ByzantineConfig, reply *struct{}) error {
	log.Printf("[Node %d] Configured as Byzantine with %d attacks", nr.Node.ID, len(args.Attacks))
	nr.Node.ConfigureByzantine(args.Attacks)
	return nil
}



func (nr *NodeRPC) SetPublicKeys(args *KeyDistribution, reply *struct{}) error {
	for nodeID, pubKey := range args.PublicKeys {
		nr.Node.SetPublicKey(nodeID, pubKey)
	}
	return nil
}





func (nr *NodeRPC) HandleViewChange(args *ViewChangeMsg, reply *bool) error {
	nr.Node.mu.Lock()
	crashed := nr.Node.Crashed
	nr.Node.mu.Unlock()

	if crashed {
		return fmt.Errorf("node %d is crashed", nr.Node.ID)
	}

	err := nr.Node.HandleViewChange(*args)
	*reply = (err == nil)
	return nil
}



func (nr *NodeRPC) HandleNewView(args *NewViewMsg, reply *bool) error {
	nr.Node.mu.Lock()
	crashed := nr.Node.Crashed
	nr.Node.mu.Unlock()

	if crashed {
		return fmt.Errorf("node %d is crashed", nr.Node.ID)
	}

	err := nr.Node.HandleNewView(*args)
	*reply = (err == nil)
	return nil
}

type NodeStatus struct {
	ID        int
	View      int
	IsLeader  bool
	Crashed   bool
	Byzantine bool
}

type ByzantineConfig struct {
	Attacks []AttackConfig
}

type KeyDistribution struct {
	PublicKeys map[int][]byte 
}

func (nr *NodeRPC) InitSmallBank(args *struct{}, reply *string) error {
	nr.Node.mu.Lock()
	defer nr.Node.mu.Unlock()

	if err := nr.Node.DB.InitializeSmallBank(); err != nil {
		*reply = fmt.Sprintf("Failed to initialize SmallBank: %v", err)
		return err
	}

	*reply = "SmallBank initialized successfully"
	return nil
}

func (nr *NodeRPC) Restore(args *struct{}, reply *string) error {
	nr.Node.mu.Lock()

	nr.Node.Crashed = false
	nr.Node.IsByzantine = false
	nr.Node.AttackConfigs = nil

	nr.Node.InViewChange = false
	nr.Node.LastHeartbeat = time.Now()

	if nr.Node.ViewChangeTimer != nil {
		nr.Node.ViewChangeTimer.Stop()
		nr.Node.ViewChangeTimer = nil
	}
	if nr.Node.NewViewTimer != nil {
		nr.Node.NewViewTimer.Stop()
		nr.Node.NewViewTimer = nil
	}

	nr.Node.IsLeader = (nr.Node.ID == nr.Node.GetLeader(nr.Node.View))

	nr.Node.mu.Unlock()

	nr.Node.StartViewChangeTimer()

	*reply = fmt.Sprintf("Node %d restored to healthy state", nr.Node.ID)
	return nil
}
