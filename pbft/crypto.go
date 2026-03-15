package pbft

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"log"
)

type KeyPair struct {
	PublicKey  ed25519.PublicKey
	PrivateKey ed25519.PrivateKey
}

func GenerateKeyPair() (KeyPair, error) {
	pub, priv, err := ed25519.GenerateKey(nil)
	if err != nil {
		return KeyPair{}, fmt.Errorf("failed to generate key pair: %v", err)
	}

	return KeyPair{
		PublicKey:  pub,
		PrivateKey: priv,
	}, nil
}

func SignMessage(msg interface{}, privateKey ed25519.PrivateKey) ([]byte, error) {
	msgBytes, err := json.Marshal(msg)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal message: %v", err)
	}

	signature := ed25519.Sign(privateKey, msgBytes)
	return signature, nil
}

func VerifySignature(msg interface{}, signature []byte, publicKey ed25519.PublicKey) bool {
	msgBytes, err := json.Marshal(msg)
	if err != nil {
		return false
	}

	return ed25519.Verify(publicKey, msgBytes, signature)
}

func ComputeDigest(msg interface{}) (string, error) {
	msgBytes, err := json.Marshal(msg)
	if err != nil {
		return "", fmt.Errorf("failed to marshal message: %v", err)
	}

	hash := sha256.Sum256(msgBytes)
	return fmt.Sprintf("%x", hash), nil
}

func VerifyPrePrepareSignature(msg PrePrepareMsg, leaderPubKey ed25519.PublicKey) bool {
	msgCopy := msg
	msgCopy.Signature = nil
	return VerifySignature(msgCopy, msg.Signature, leaderPubKey)
}

func VerifyPrepareSignature(msg PrepareMsg, senderPubKey ed25519.PublicKey) bool {
	msgCopy := msg
	msgCopy.Signature = nil
	return VerifySignature(msgCopy, msg.Signature, senderPubKey)
}

func VerifyCommitSignature(msg CommitMsg, leaderPubKey ed25519.PublicKey) bool {
	msgCopy := msg
	msgCopy.Signature = nil
	return VerifySignature(msgCopy, msg.Signature, leaderPubKey)
}

func VerifyViewChangeSignature(msg ViewChangeMsg, senderPubKey ed25519.PublicKey) bool {
	msgCopy := msg
	msgCopy.Signature = nil
	return VerifySignature(msgCopy, msg.Signature, senderPubKey)
}

func VerifyNewViewSignature(msg NewViewMsg, leaderPubKey ed25519.PublicKey) bool {
	signature := msg.Signature
	msgCopy := msg
	msgCopy.Signature = nil

	if msgCopy.PrePrepares == nil {
		msgCopy.PrePrepares = []PrePrepareMsg{}
	}

	msgBytes, err := json.Marshal(msgCopy)
	if err != nil {
		log.Printf("[CRYPTO] Failed to marshal NewViewMsg for verification: %v", err)
		return false
	}

	return ed25519.Verify(leaderPubKey, msgBytes, signature)
}

func CorruptSignature() []byte {
	return []byte("INVALID_SIGNATURE_ATTACK")
}
