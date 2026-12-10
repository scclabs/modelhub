/*
Copyright 2026 Taizeng Wu.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package publish

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sync/atomic"

	"golang.org/x/sync/errgroup"
)

// WarmupResult reports bytes and files read into the node page cache / CSI cache.
type WarmupResult struct {
	Dir   string `json:"dir"`
	Files int    `json:"files"`
	Bytes int64  `json:"bytes"`
}

// Warmup sequentially reads all regular files in dir into page cache / client cache.
func Warmup(ctx context.Context, dir string, concurrency int) (*WarmupResult, error) {
	if dir == "" {
		return nil, errors.New("dir is required")
	}
	if concurrency <= 0 {
		concurrency = 4
	}
	var paths []string
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.Type().IsRegular() {
			paths = append(paths, p)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	var totalBytes atomic.Int64
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(concurrency)
	for _, p := range paths {
		g.Go(func() error {
			if err := gctx.Err(); err != nil {
				return err
			}
			f, err := os.Open(p)
			if err != nil {
				return err
			}
			defer func() { _ = f.Close() }()
			bufPtr := hashBufPool.Get().(*[]byte)
			n, cerr := io.CopyBuffer(io.Discard, f, *bufPtr)
			hashBufPool.Put(bufPtr)
			if cerr != nil {
				return cerr
			}
			totalBytes.Add(n)
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return nil, err
	}
	return &WarmupResult{
		Dir:   dir,
		Files: len(paths),
		Bytes: totalBytes.Load(),
	}, nil
}
