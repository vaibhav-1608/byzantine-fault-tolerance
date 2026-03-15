package store

import (
	"database/sql"
	"fmt"

	_ "github.com/mattn/go-sqlite3"
)








type Datastore struct {
	db *sql.DB
}






func New(dbPath string) (*Datastore, error) {
	db, err := sql.Open("sqlite3", dbPath)
	if err != nil {
		return nil, fmt.Errorf("failed to open database: %v", err)
	}

	query := `
	CREATE TABLE IF NOT EXISTS balances (
		client TEXT PRIMARY KEY,
		balance INTEGER NOT NULL
	);`

	if _, err := db.Exec(query); err != nil {
		return nil, fmt.Errorf("failed to create table: %v", err)
	}

	
	usersTable := `
	CREATE TABLE IF NOT EXISTS users (
		customer_id TEXT PRIMARY KEY,
		name TEXT NOT NULL
	);`

	if _, err := db.Exec(usersTable); err != nil {
		return nil, fmt.Errorf("failed to create users table: %v", err)
	}

	
	savingsTable := `
	CREATE TABLE IF NOT EXISTS savings (
		customer_id TEXT PRIMARY KEY,
		balance INTEGER NOT NULL,
		FOREIGN KEY (customer_id) REFERENCES users(customer_id)
	);`

	if _, err := db.Exec(savingsTable); err != nil {
		return nil, fmt.Errorf("failed to create savings table: %v", err)
	}

	
	checkingTable := `
	CREATE TABLE IF NOT EXISTS checking (
		customer_id TEXT PRIMARY KEY,
		balance INTEGER NOT NULL,
		FOREIGN KEY (customer_id) REFERENCES users(customer_id)
	);`

	if _, err := db.Exec(checkingTable); err != nil {
		return nil, fmt.Errorf("failed to create checking table: %v", err)
	}

	return &Datastore{db: db}, nil
}







func (ds *Datastore) SetBalance(client string, balance int) error {
	query := `
	INSERT INTO balances (client, balance)
	VALUES (?, ?)
	ON CONFLICT(client) DO UPDATE SET balance = excluded.balance;`

	_, err := ds.db.Exec(query, client, balance)
	if err != nil {
		return fmt.Errorf("failed to set balance for %s: %v", client, err)
	}
	return nil
}




func (ds *Datastore) GetBalance(client string) (int, error) {
	var balance int
	query := `SELECT balance FROM balances WHERE client = ?;`

	err := ds.db.QueryRow(query, client).Scan(&balance)
	if err == sql.ErrNoRows {
		
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("failed to get balance for %s: %v", client, err)
	}

	return balance, nil
}




func (ds *Datastore) GetDB() (map[string]int, error) {
	rows, err := ds.db.Query("SELECT client, balance FROM balances ORDER BY client;")
	if err != nil {
		return nil, fmt.Errorf("failed to query database: %v", err)
	}
	defer rows.Close()

	balances := make(map[string]int)
	for rows.Next() {
		var client string
		var balance int
		if err := rows.Scan(&client, &balance); err != nil {
			return nil, fmt.Errorf("failed to scan row: %v", err)
		}
		balances[client] = balance
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating rows: %v", err)
	}

	return balances, nil
}

func (ds *Datastore) ResetDB() error {
	
	if _, err := ds.db.Exec("DELETE FROM balances;"); err != nil {
		return fmt.Errorf("failed to clear balances: %v", err)
	}

	

	clients := []string{"A", "B", "C", "D", "E", "F", "G", "H", "I", "J"}
	for _, client := range clients {
		if err := ds.SetBalance(client, 10); err != nil {
			return fmt.Errorf("failed to initialize %s: %v", client, err)
		}
	}

	return nil
}



func (ds *Datastore) Close() error {
	if ds.db != nil {
		return ds.db.Close()
	}
	return nil
}

func (ds *Datastore) GetSavings(customerID string) (int, error) {
	var balance int
	query := `SELECT balance FROM savings WHERE customer_id = ?;`

	err := ds.db.QueryRow(query, customerID).Scan(&balance)
	if err == sql.ErrNoRows {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("failed to get savings for %s: %v", customerID, err)
	}

	return balance, nil
}


func (ds *Datastore) SetSavings(customerID string, balance int) error {
	query := `
	INSERT INTO savings (customer_id, balance)
	VALUES (?, ?)
	ON CONFLICT(customer_id) DO UPDATE SET balance = excluded.balance;`

	_, err := ds.db.Exec(query, customerID, balance)
	if err != nil {
		return fmt.Errorf("failed to set savings for %s: %v", customerID, err)
	}
	return nil
}

func (ds *Datastore) GetChecking(customerID string) (int, error) {
	var balance int
	query := `SELECT balance FROM checking WHERE customer_id = ?;`

	err := ds.db.QueryRow(query, customerID).Scan(&balance)
	if err == sql.ErrNoRows {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("failed to get checking for %s: %v", customerID, err)
	}

	return balance, nil
}


func (ds *Datastore) SetChecking(customerID string, balance int) error {
	query := `
	INSERT INTO checking (customer_id, balance)
	VALUES (?, ?)
	ON CONFLICT(customer_id) DO UPDATE SET balance = excluded.balance;`

	_, err := ds.db.Exec(query, customerID, balance)
	if err != nil {
		return fmt.Errorf("failed to set checking for %s: %v", customerID, err)
	}
	return nil
}

func (ds *Datastore) CreateUser(customerID, name string) error {
	query := `
	INSERT INTO users (customer_id, name)
	VALUES (?, ?)
	ON CONFLICT(customer_id) DO UPDATE SET name = excluded.name;`

	_, err := ds.db.Exec(query, customerID, name)
	if err != nil {
		return fmt.Errorf("failed to create user %s: %v", customerID, err)
	}
	return nil
}



func (ds *Datastore) InitializeSmallBank() error {
	
	if _, err := ds.db.Exec("DELETE FROM checking;"); err != nil {
		return fmt.Errorf("failed to clear checking: %v", err)
	}
	if _, err := ds.db.Exec("DELETE FROM savings;"); err != nil {
		return fmt.Errorf("failed to clear savings: %v", err)
	}
	if _, err := ds.db.Exec("DELETE FROM users;"); err != nil {
		return fmt.Errorf("failed to clear users: %v", err)
	}

	
	customers := []string{"A", "B", "C", "D", "E", "F", "G", "H", "I", "J"}
	for _, customerID := range customers {

		if err := ds.CreateUser(customerID, "Customer "+customerID); err != nil {
			return err
		}

		
		if err := ds.SetSavings(customerID, 10000); err != nil {
			return err
		}

		
		if err := ds.SetChecking(customerID, 10000); err != nil {
			return err
		}
	}

	return nil
}
