package main

import (
	"encoding/binary"
	"os"
	"sync"
)

// pcmBuf is the pooled wrapper for the bot-WAV PCM conversion scratch buffer.
// Pooled so the per-200ms allocation in tickBotWAV is eliminated under load.
type pcmBuf struct{ b []byte }

var pcmBufPool = sync.Pool{
	New: func() any { return &pcmBuf{b: make([]byte, 0, 3200)} }, // 200ms PCM16 at 8kHz
}

// Precomputed conversion tables — filled once at startup so the per-sample
// hot path is a single table lookup instead of a branchy arithmetic loop.
var (
	mulawEncodeTable [65536]byte  // uint16(PCM16 sample) -> mu-law byte
	mulawDecodeTable [256]int16   // mu-law byte -> PCM16 sample
)

func init() {
	for i := 0; i < 65536; i++ {
		mulawEncodeTable[i] = encodeMulaw(int16(uint16(i)))
	}
	for i := 0; i < 256; i++ {
		mulawDecodeTable[i] = decodeMulaw(byte(i))
	}
}

// pcm16ToMulaw converts raw PCM16LE bytes to G.711 mu-law.
func pcm16ToMulaw(pcm []byte) []byte {
	n := len(pcm) / 2
	out := make([]byte, n)
	for i := range out {
		out[i] = mulawEncodeTable[binary.LittleEndian.Uint16(pcm[i*2:])]
	}
	return out
}

// pcm16ToMulawInto converts PCM16LE into dst, reusing dst's backing array
// when it is large enough. Used on the 20ms hot path to avoid per-tick allocs.
func pcm16ToMulawInto(dst, pcm []byte) []byte {
	n := len(pcm) / 2
	if cap(dst) < n {
		dst = make([]byte, n)
	}
	dst = dst[:n]
	for i := 0; i < n; i++ {
		dst[i] = mulawEncodeTable[binary.LittleEndian.Uint16(pcm[i*2:])]
	}
	return dst
}

// mulawToPCM16 converts G.711 mu-law bytes to PCM16LE.
func mulawToPCM16(mulaw []byte) []byte {
	out := make([]byte, len(mulaw)*2)
	for i, b := range mulaw {
		binary.LittleEndian.PutUint16(out[i*2:], uint16(mulawDecodeTable[b]))
	}
	return out
}

// mulawToPCM16Into converts mu-law into dst, reusing dst's backing array when
// it is large enough. Used with pcmBufPool in tickBotWAV to avoid per-flush allocs.
func mulawToPCM16Into(dst, mulaw []byte) []byte {
	need := len(mulaw) * 2
	if cap(dst) < need {
		dst = make([]byte, need)
	}
	dst = dst[:need]
	for i, b := range mulaw {
		binary.LittleEndian.PutUint16(dst[i*2:], uint16(mulawDecodeTable[b]))
	}
	return dst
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
