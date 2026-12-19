package parser

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestDirectInvocation(t *testing.T) {
	for _, tt := range []struct {
		command string
		want    bool
	}{
		{`kata list`, true},
		{`kata show $issue`, true},
		{`kata show $(echo issue)`, false},
		{`kata show <(echo issue)`, false},
		{`timeout 5 kata list`, false},
		{`bash -lc 'kata list'`, false},
		{`env A=b command kata list`, false},
		{`./run.sh`, false},
		{`nohup kata list`, false},
		{`kata list &`, false},
		{`kata list | cat`, false},
		{`echo $(kata list)`, false},
		{`kata list; kata list`, false},
		{`f() { kata list; }; f`, false},
		{`eval 'kata list'`, false},
	} {
		t.Run(tt.command, func(t *testing.T) {
			assert.Equal(t, tt.want, DirectInvocation(`{"command":`+"\""+tt.command+"\""+`}`, "kata"))
		})
	}
	assert.False(t, DirectInvocation(`{"command":"kata list","async":true}`, "kata"))
	assert.False(t, DetachedCommand(`{"command":"bash -lc 'kata list'"}`))
	assert.False(t, DirectInvocation(`{"command":["bash","-lc","kata list"]}`, "kata"))
	assert.False(t, DirectInvocation(`{"command":"kata list","run_in_background":true}`, "kata"))
}
