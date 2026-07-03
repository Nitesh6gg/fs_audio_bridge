package main

import (
	"encoding/binary"
	"os"
)

// pcm16ToMulaw converts raw PCM16LE bytes to G.711 mu-law.
func pcm16ToMulaw(pcm []byte) []byte {
	n := len(pcm) / 2
	out := make([]byte, n)
	for i := range out {
		s := int16(binary.LittleEndian.Uint16(pcm[i*2:]))
		out[i] = encodeMulaw(s)
	}
	return out
}

// mulawToPCM16 converts G.711 mu-law bytes to PCM16LE.
func mulawToPCM16(mulaw []byte) []byte {
	out := make([]byte, len(mulaw)*2)
	for i, b := range mulaw {
		binary.LittleEndian.PutUint16(out[i*2:], uint16(decodeMulaw(b)))
	}
	return out
}

// makeSilence returns n bytes of mu-law silence (0xFF = zero PCM).
func makeSilence(n int) []byte {
	buf := make([]byte, n)
	for i := range buf {
		buf[i] = 0xFF
	}
	return buf
}

// encodeMulaw encodes a 16-bit linear PCM sample to G.711 mu-law.
func encodeMulaw(s int16) byte {
	const (
		bias = 0x84
		clip = 32635
	)
	sign := byte(0)
	v := int32(s)
	if v < 0 {
		v = -v
		sign = 0x80
	}
	if v > clip {
		v = clip
	}
	v += bias
	exp := byte(7)
	for exp > 0 && v&0x4000 == 0 {
		exp--
		v <<= 1
	}
	mantissa := byte((v >> 10) & 0x0f)
	return ^(sign | (exp << 4) | mantissa)
}

// decodeMulaw decodes a G.711 mu-law byte to a 16-bit linear PCM sample.
func decodeMulaw(u byte) int16 {
	u = ^u
	sign := int32(1)
	if u&0x80 != 0 {
		sign = -1
		u &= 0x7f
	}
	exp := int32((u >> 4) & 0x07)
	mantissa := int32(u & 0x0f)
	x := ((mantissa<<3)+0x84)<<exp - 0x84
	return int16(sign * x)
}

// writePCMWAV writes a standard 16-bit PCM mono 8kHz WAV file.
// FreeSWITCH session:execute("playback", path) plays this natively.
func writePCMWAV(path string, pcm []byte) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()

	dataLen := uint32(len(pcm))
	hdr := make([]byte, 44)

	copy(hdr[0:], "RIFF")
	binary.LittleEndian.PutUint32(hdr[4:], 36+dataLen) // file size - 8
	copy(hdr[8:], "WAVE")
	copy(hdr[12:], "fmt ")
	binary.LittleEndian.PutUint32(hdr[16:], 16)    // PCM fmt chunk size
	binary.LittleEndian.PutUint16(hdr[20:], 1)     // PCM format tag
	binary.LittleEndian.PutUint16(hdr[22:], 1)     // mono
	binary.LittleEndian.PutUint32(hdr[24:], 8000)  // sample rate
	binary.LittleEndian.PutUint32(hdr[28:], 16000) // byte rate = 8000 * 1 * 2
	binary.LittleEndian.PutUint16(hdr[32:], 2)     // block align = 1 * 2
	binary.LittleEndian.PutUint16(hdr[34:], 16)    // bits per sample
	copy(hdr[36:], "data")
	binary.LittleEndian.PutUint32(hdr[40:], dataLen)

	if _, err := f.Write(hdr); err != nil {
		return err
	}
	_, err = f.Write(pcm)
	return err
}
