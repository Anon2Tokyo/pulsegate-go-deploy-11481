package pgwire

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

func pbkdf2HMACSHA256(password, salt []byte, iter int) []byte {
	mac := func(msg []byte) []byte {
		h := hmac.New(sha256.New, password)
		h.Write(msg)
		return h.Sum(nil)
	}
	u := make([]byte, len(salt)+4)
	copy(u, salt)
	binary.BigEndian.PutUint32(u[len(salt):], 1)
	u = mac(u)
	result := make([]byte, len(u))
	copy(result, u)
	for i := 1; i < iter; i++ {
		u = mac(u)
		for j := range result {
			result[j] ^= u[j]
		}
	}
	return result
}

func hmacSHA256(key, data []byte) []byte {
	h := hmac.New(sha256.New, key)
	h.Write(data)
	return h.Sum(nil)
}

func parseSCRAMAttributes(msg string) map[string]string {
	out := make(map[string]string)
	for _, part := range strings.Split(msg, ",") {
		if idx := strings.IndexByte(part, '='); idx > 0 {
			out[part[:idx]] = part[idx+1:]
		}
	}
	return out
}

func scramClientProof(password, clientFirstBare, serverFirst string) (clientFinal string, expectedServerSig []byte, err error) {
	attrs := parseSCRAMAttributes(serverFirst)
	serverNonce := attrs["r"]
	saltB64 := attrs["s"]
	iterStr := attrs["i"]
	if serverNonce == "" || saltB64 == "" || iterStr == "" {
		return "", nil, errors.New("pgwire: malformed SCRAM server-first-message")
	}
	salt, err := base64.StdEncoding.DecodeString(saltB64)
	if err != nil {
		return "", nil, fmt.Errorf("pgwire: invalid SCRAM salt: %w", err)
	}
	iter, err := strconv.Atoi(iterStr)
	if err != nil || iter <= 0 {
		return "", nil, errors.New("pgwire: invalid SCRAM iteration count")
	}
	saltedPassword := pbkdf2HMACSHA256([]byte(password), salt, iter)
	clientKey := hmacSHA256(saltedPassword, []byte("Client Key"))
	storedKey := sha256.Sum256(clientKey)
	clientFinalWithoutProof := "c=biws,r=" + serverNonce
	authMessage := clientFirstBare + "," + serverFirst + "," + clientFinalWithoutProof
	clientSig := hmacSHA256(storedKey[:], []byte(authMessage))
	proof := make([]byte, len(clientKey))
	for i := range clientKey {
		proof[i] = clientKey[i] ^ clientSig[i]
	}
	serverKey := hmacSHA256(saltedPassword, []byte("Server Key"))
	serverSig := hmacSHA256(serverKey, []byte(authMessage))
	clientFinal = clientFinalWithoutProof + ",p=" + base64.StdEncoding.EncodeToString(proof)
	return clientFinal, serverSig, nil
}

func (c *Conn) authSCRAMSHA256(password string, mechPayload []byte) error {
	mechs := strings.Split(string(mechPayload), "\x00")
	found := false
	for _, m := range mechs {
		if m == "SCRAM-SHA-256" {
			found = true
			break
		}
	}
	if !found {
		return errors.New("pgwire: server did not advertise SCRAM-SHA-256")
	}

	nonceBytes := make([]byte, 18)
	if _, err := rand.Read(nonceBytes); err != nil {
		return err
	}
	clientNonce := base64.StdEncoding.EncodeToString(nonceBytes)
	clientFirstBare := "n=,r=" + clientNonce
	clientFirst := "n,," + clientFirstBare

	// SASLInitialResponse: mechanism\0 + int32(len) + clientFirst
	mechName := "SCRAM-SHA-256"
	initBuf := make([]byte, 0, len(mechName)+1+4+len(clientFirst))
	initBuf = append(initBuf, mechName...)
	initBuf = append(initBuf, 0)
	var lenBuf [4]byte
	binary.BigEndian.PutUint32(lenBuf[:], uint32(len(clientFirst)))
	initBuf = append(initBuf, lenBuf[:]...)
	initBuf = append(initBuf, clientFirst...)
	if err := c.writeMsg('p', initBuf); err != nil {
		return err
	}

	// Expect AuthenticationSASLContinue (authType 11)
	msgType, payload, err := c.readMsg()
	if err != nil {
		return err
	}
	if msgType == 'E' {
		return errors.New("pgwire: " + parseError(payload))
	}
	if msgType != 'R' || len(payload) < 4 || binary.BigEndian.Uint32(payload[:4]) != 11 {
		return errors.New("pgwire: expected AuthenticationSASLContinue")
	}
	serverFirst := string(payload[4:])
	attrs := parseSCRAMAttributes(serverFirst)
	if !strings.HasPrefix(attrs["r"], clientNonce) {
		return errors.New("pgwire: SCRAM server nonce mismatch")
	}

	clientFinal, expectedServerSig, err := scramClientProof(password, clientFirstBare, serverFirst)
	if err != nil {
		return err
	}
	if err := c.writeMsg('p', []byte(clientFinal)); err != nil {
		return err
	}

	// Expect AuthenticationSASLFinal (authType 12)
	msgType, payload, err = c.readMsg()
	if err != nil {
		return err
	}
	if msgType == 'E' {
		return errors.New("pgwire: " + parseError(payload))
	}
	if msgType != 'R' || len(payload) < 4 || binary.BigEndian.Uint32(payload[:4]) != 12 {
		return errors.New("pgwire: expected AuthenticationSASLFinal")
	}
	finalAttrs := parseSCRAMAttributes(string(payload[4:]))
	gotSig, err := base64.StdEncoding.DecodeString(finalAttrs["v"])
	if err != nil || !hmac.Equal(gotSig, expectedServerSig) {
		return errors.New("pgwire: SCRAM server signature verification failed")
	}
	return nil
}
