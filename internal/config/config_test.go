package config

import "testing"

func TestResolveJavaOrigin(t *testing.T) {
	cases := []struct {
		raw, env string
		want     string
		wantErr  bool
	}{
		{"", "", "", false},
		{"", "dev", "http://dev-qits-events:8080", false},
		{"off", "dev", "", false},
		{"OFF", "dev", "", false},
		{"https://events-java.qits.example.test/", "dev", "https://events-java.qits.example.test", false},
		{"not-a-url", "dev", "", true},
	}
	for _, tc := range cases {
		got, err := ResolveJavaOrigin(tc.raw, tc.env)
		if (err != nil) != tc.wantErr {
			t.Fatalf("ResolveJavaOrigin(%q, %q) err=%v wantErr=%v", tc.raw, tc.env, err, tc.wantErr)
		}
		if got != tc.want {
			t.Fatalf("ResolveJavaOrigin(%q, %q) = %q, want %q", tc.raw, tc.env, got, tc.want)
		}
	}
}
