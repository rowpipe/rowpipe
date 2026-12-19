package remote

import "io/fs"

// SetFSWrapForTest lets the external tests observe which directories a walk reads.
func (l *Local) SetFSWrapForTest(wrap func(fs.FS) fs.FS) { l.wrapFS = wrap }
