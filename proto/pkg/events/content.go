package events

// This file holds the content model of the log: a message's content is a
// list of parts, and a part is either text or a reference to media held in a
// store (common.MediaStore). Bytes never enter the log; a Media part names
// where they live, so the log stays small and the store swappable.

// ContentPart is one piece of a message's content: text, or media by
// reference. Exactly one of Text and Media is set.
type ContentPart struct {
	Text  string    `json:"text,omitempty"`
	Media *MediaRef `json:"media,omitempty"`
}

// MediaRef names media held in a store. Key is the store's own identifier,
// opaque to the log; Store names which configured store holds it, for a
// deployment that runs more than one.
type MediaRef struct {
	Store  string `json:"store,omitempty"`
	Key    string `json:"key"`
	Mime   string `json:"mime"`
	Size   int64  `json:"size,omitempty"`
	SHA256 string `json:"sha256,omitempty"`
}

// ToolResult is a tool's structured outcome: text, plus media parts where the
// tool produced any (an image, an audio sample). It is what a
// ToolResultPayload carries when the result is more than plain text.
type ToolResult struct {
	Text  string        `json:"text,omitempty"`
	Parts []ContentPart `json:"parts,omitempty"`
}

// TextContent wraps s as a single text part, the shape every text-only
// message takes.
func TextContent(s string) []ContentPart {
	return []ContentPart{{Text: s}}
}

// PartsText returns the text of a part list: the Text of each text part, and
// a placeholder for each media part, since the bytes are not in the log.
func PartsText(parts []ContentPart) string {
	out := ""
	for i, part := range parts {
		if i > 0 {
			out += "\n"
		}
		if part.Media != nil {
			out += "[" + part.Media.Mime + " " + part.Media.Key + "]"
		} else {
			out += part.Text
		}
	}
	return out
}
