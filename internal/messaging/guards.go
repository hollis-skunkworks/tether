package messaging

import (
	"strings"
	"unicode"
)

// ackWords are the words of a bare acknowledgement. A message made only of these, short and with
// no reference, carries nothing and is refused (it would only start an acknowledgement chain).
var ackWords = map[string]bool{
	"ok": true, "okay": true, "k": true, "thanks": true, "thank": true, "thx": true, "ty": true, "you": true,
	"got": true, "it": true, "noted": true, "ack": true, "acknowledged": true, "cool": true, "great": true,
	"perfect": true, "sounds": true, "good": true, "yep": true, "yes": true, "yeah": true, "sure": true,
	"will": true, "do": true, "done": true, "np": true, "roger": true, "understood": true, "nice": true,
	"awesome": true, "appreciated": true, "much": true, "so": true, "very": true, "a": true, "lot": true,
	"👍": true, "🙏": true,
}

const bareAckMaxRunes = 20

// bareAck reports whether text is only an acknowledgement.
func bareAck(text, ref string) bool {
	text = strings.TrimSpace(text)
	if text == "" {
		return true
	}
	if ref != "" || len([]rune(text)) >= bareAckMaxRunes {
		return false
	}
	words := strings.FieldsFunc(strings.ToLower(text), func(r rune) bool {
		return unicode.IsSpace(r) || (unicode.IsPunct(r) && r != '\'')
	})
	if len(words) == 0 {
		return true
	}
	for _, w := range words {
		if !ackWords[w] {
			return false
		}
	}
	return true
}
