package seal

import (
	"crypto/rand"
	"fmt"
)

// GenerateKeyring creates a keyring containing a single freshly generated
// random key with id 1.
func GenerateKeyring() (*Keyring, error) {
	key := make([]byte, KeySize)
	if _, err := rand.Read(key); err != nil {
		return nil, fmt.Errorf("seal: generate key: %w", err)
	}
	return NewKeyring(1, map[uint32][]byte{1: key})
}

// Rotate returns a new keyring with an additional freshly generated key that
// becomes active. Existing keys are retained for decryption.
func (k *Keyring) Rotate() (*Keyring, error) {
	next := uint32(0)
	for id := range k.keys {
		if id > next {
			next = id
		}
	}
	next++
	key := make([]byte, KeySize)
	if _, err := rand.Read(key); err != nil {
		return nil, fmt.Errorf("seal: generate key: %w", err)
	}
	keys := make(map[uint32][]byte, len(k.keys)+1)
	for id, v := range k.keys {
		keys[id] = v
	}
	keys[next] = key
	return NewKeyring(next, keys)
}
