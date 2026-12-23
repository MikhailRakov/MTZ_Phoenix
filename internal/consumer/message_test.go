package consumer

import (
	"encoding/json"
	"errors"
	"testing"

	"mtz_phoenix/internal/impjob"
)

func TestDecodeMessage(t *testing.T) {
	raw := []byte(`{
		"user_id":"uid-1",
		"solution_id":"sid-1",
		"s3_file_key":"users/uid-1/solutions/sid-1/raw/raw.zip",
		"metadata_key":"users/uid-1/solutions/sid-1/raw/station_metadata.json",
		"task_id":"task-1",
		"timestamp":1760000000,
		"params":{"rotation":15}
	}`)
	msg, err := DecodeMessage(raw)
	if err != nil {
		t.Fatalf("DecodeMessage: %v", err)
	}
	if msg.UserID != "uid-1" || msg.SolutionID != "sid-1" || msg.TaskID != "task-1" {
		t.Fatalf("неожиданные поля сообщения: %+v", msg)
	}
	if msg.Timestamp != 1760000000 || msg.Params.Rotation != 15 {
		t.Fatalf("не разобраны timestamp/params: %+v", msg)
	}
	if err := msg.Validate(); err != nil {
		t.Fatalf("Valid Validate: %v", err)
	}

	if _, err := DecodeMessage([]byte(`{"user_id":`)); !errors.Is(err, impjob.ErrPermanent) {
		t.Fatalf("ошибка битого JSON должна быть permanent, получено %v", err)
	}
}

func TestMessageValidate(t *testing.T) {
	valid := Message{
		UserID:      "uid-1",
		SolutionID:  "sid-1",
		S3FileKey:   "users/uid-1/solutions/sid-1/raw/raw.zip",
		MetadataKey: "users/uid-1/solutions/sid-1/raw/station_metadata.json",
		TaskID:      "task-1",
	}

	tests := []struct {
		name   string
		mutate func(*Message)
	}{
		{name: "valid key", mutate: func(*Message) {}},
		{
			name: "valid s3 uri",
			mutate: func(m *Message) {
				m.S3FileKey = "s3://bucket/users/uid-1/solutions/sid-1/raw/raw.zip"
			},
		},
		{
			name: "metadata without leading slash",
			mutate: func(m *Message) {
				m.MetadataKey = "/users/uid-1/solutions/sid-1/raw/station_metadata.json"
			},
		},
		{name: "empty user", mutate: func(m *Message) { m.UserID = "" }},
		{name: "user with slash", mutate: func(m *Message) { m.UserID = "../uid" }},
		{name: "empty solution", mutate: func(m *Message) { m.SolutionID = "" }},
		{name: "empty task", mutate: func(m *Message) { m.TaskID = "  " }},
		{name: "empty input", mutate: func(m *Message) { m.S3FileKey = "" }},
		{name: "leading slash", mutate: func(m *Message) { m.S3FileKey = "/" + m.S3FileKey }},
		{
			name: "path traversal",
			mutate: func(m *Message) {
				m.S3FileKey = "users/uid-1/solutions/sid-1/raw/../../other/file.zip"
			},
		},
		{
			name: "foreign solution input",
			mutate: func(m *Message) {
				m.S3FileKey = "users/uid-1/solutions/sid-2/raw/raw.zip"
			},
		},
		{
			name: "foreign metadata",
			mutate: func(m *Message) {
				m.MetadataKey = "users/uid-2/solutions/sid-1/raw/station_metadata.json"
			},
		},
		{
			name: "bad s3 uri",
			mutate: func(m *Message) {
				m.S3FileKey = "s3://only-bucket"
			},
		},
		{
			name: "invalid params",
			mutate: func(m *Message) {
				m.Params.Rotation = 361
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			msg := valid
			tt.mutate(&msg)
			err := msg.Validate()
			if tt.name == "valid key" || tt.name == "valid s3 uri" || tt.name == "metadata without leading slash" {
				if err != nil {
					t.Fatalf("Validate: %v", err)
				}
				return
			}
			if !errors.Is(err, impjob.ErrPermanent) {
				t.Fatalf("ожидалась permanent-ошибка, получено %v", err)
			}
		})
	}
}

func TestMessageValidateBucket(t *testing.T) {
	msg := Message{
		UserID:     "uid-1",
		SolutionID: "sid-1",
		S3FileKey:  "s3://bucket-a/users/uid-1/solutions/sid-1/raw/raw.zip",
		TaskID:     "task-1",
	}
	if err := msg.ValidateBucket("bucket-a"); err != nil {
		t.Fatalf("свой bucket должен приниматься: %v", err)
	}
	if err := msg.ValidateBucket("bucket-b"); !errors.Is(err, impjob.ErrPermanent) {
		t.Fatalf("чужой bucket должен отклоняться, получено %v", err)
	}

	msg.S3FileKey = "users/uid-1/solutions/sid-1/raw/raw.zip"
	if err := msg.ValidateBucket("bucket-b"); err != nil {
		t.Fatalf("обычный S3-ключ использует настроенный bucket: %v", err)
	}
}

func TestMessagePaths(t *testing.T) {
	msg := Message{
		UserID:      "uid-1",
		SolutionID:  "sid-1",
		S3FileKey:   "users/uid-1/solutions/sid-1/raw/raw.zip",
		MetadataKey: "/users/uid-1/solutions/sid-1/raw/station_metadata.json",
		TaskID:      "task-1",
	}
	if got, want := msg.InputPath("bucket-a"), "s3://bucket-a/users/uid-1/solutions/sid-1/raw/raw.zip"; got != want {
		t.Fatalf("InputPath = %q, want %q", got, want)
	}
	if got, want := msg.StatusKey(), "users/uid-1/solutions/sid-1/status.json"; got != want {
		t.Fatalf("StatusKey = %q, want %q", got, want)
	}
	if got, want := msg.ResultKey(), "users/uid-1/solutions/sid-1/results/Profiles.dat"; got != want {
		t.Fatalf("ResultKey = %q, want %q", got, want)
	}
	if got, want := msg.MetadataObjectKey(), "users/uid-1/solutions/sid-1/raw/station_metadata.json"; got != want {
		t.Fatalf("MetadataObjectKey = %q, want %q", got, want)
	}

	var status StatusPayload
	if err := json.Unmarshal([]byte(`{"status":"queued"}`), &status); err != nil {
		t.Fatalf("status JSON должен разбираться: %v", err)
	}
}
