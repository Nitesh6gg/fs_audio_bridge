package main

import (
	"bufio"
	"fmt"
	"log"
	"net"
	"strings"
	"time"
)

// eslHangup connects to FreeSWITCH ESL and kills the channel for the given UUID.
// Called asynchronously from session.stop() so it never blocks the shutdown path.
func eslHangup(uuid string) {
	conn, err := net.DialTimeout("tcp", eslHost+":"+eslPort, 3*time.Second)
	if err != nil {
		log.Printf("[esl] connect error: %v", err)
		return
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(5 * time.Second))

	r := bufio.NewReader(conn)

	// ESL sends "Content-Type: auth/request\n\n" on connect.
	if err := eslReadUntil(r, "auth/request"); err != nil {
		log.Printf("[esl] wait auth/request: %v", err)
		return
	}

	fmt.Fprintf(conn, "auth %s\n\n", eslPassword)

	// ESL replies with "Content-Type: command/reply\nReply-Text: +OK accepted\n\n"
	if err := eslReadUntil(r, "Reply-Text"); err != nil {
		log.Printf("[esl] wait auth reply: %v", err)
		return
	}

	fmt.Fprintf(conn, "api uuid_kill %s\n\n", uuid)
	log.Printf("[esl] uuid_kill %s", uuid)
}

// eslReadUntil reads lines until one contains needle or an error occurs.
func eslReadUntil(r *bufio.Reader, needle string) error {
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return err
		}
		if strings.Contains(line, needle) {
			return nil
		}
	}
}
