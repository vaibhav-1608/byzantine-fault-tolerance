package pbft


type Transaction struct {
	Type     string
	Sender   string
	Receiver string
	Amount   int
}


const (
	TxBalance          = "balance"
	TxTransfer         = "transfer"
	TxTransactSavings  = "transact_savings"  
	TxDepositChecking  = "deposit_checking"  
	TxWriteCheck       = "write_check"       
	TxAmalgamate       = "amalgamate"        
	TxSendPayment      = "send_payment"      
)

func (t Transaction) IsBalance() bool {
	return t.Type == TxBalance
}

func (t Transaction) IsTransfer() bool {
	return t.Type == TxTransfer
}

func (t Transaction) IsSmallBank() bool {
	return t.Type == TxTransactSavings ||
		t.Type == TxDepositChecking ||
		t.Type == TxWriteCheck ||
		t.Type == TxAmalgamate ||
		t.Type == TxSendPayment
}

func (t Transaction) IsReadOnly() bool {
	return t.Type == TxBalance
}


type ClientRequest struct {
	RequestID   string
	ClientID    string
	Timestamp   int64
	Transaction Transaction
	Signature   []byte
}


type ClientReply struct {
	RequestID string
	ClientID  string
	View      int
	Success   bool
	Balance   int
	Message   string
	Timestamp int64
}


type PrePrepareMsg struct {
	View      int
	SeqNum    int
	Digest    string
	Request   ClientRequest
	Signature []byte
}


type PrepareMsg struct {
	View      int
	SeqNum    int
	Digest    string
	NodeID    int
	Signature []byte
}


type CommitMsg struct {
	View         int
	SeqNum       int
	Digest       string
	PrepareProof []PrepareMsg
	Signature    []byte
}


type ViewChangeMsg struct {
	NewView       int
	LastStableSeq int
	PreparedCerts map[int]PreparedCert
	NodeID        int
	Signature     []byte
}


type PreparedCert struct {
	PrePrepare PrePrepareMsg
	Prepares   []PrepareMsg
}


type NewViewMsg struct {
	NewView         int
	ViewChangeProof []ViewChangeMsg
	PrePrepares     []PrePrepareMsg
	Signature       []byte
}

type AttackType string

const (
	AttackCrash        AttackType = "crash"
	AttackSign         AttackType = "sign"
	AttackTiming       AttackType = "time"
	AttackDark         AttackType = "dark"
	AttackEquivocation AttackType = "equivocation"
)

type AttackConfig struct {
	Type    AttackType
	Targets []int
	Delay   int64
}


type PrintStatusArgs struct {
	SeqNum int
}


type Status string

const (
	StatusPrePrepared Status = "PP"
	StatusPrepared    Status = "P"
	StatusCommitted   Status = "C"
	StatusExecuted    Status = "E"
	StatusNone        Status = "X"
)


type TestSet struct {
	SetNumber    int
	Transactions []Transaction
	LiveNodes    []int
	Byzantine    []int
	Attacks      []AttackConfig
}
