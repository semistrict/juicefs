package cmd

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/juicedata/juicefs/pkg/utils"
	"github.com/juicedata/juicefs/pkg/vfs"
	"github.com/urfave/cli/v2"
)

type mappingPlanResponse struct {
	Target  string              `json:"target"`
	Offset  uint64              `json:"offset"`
	Len     uint64              `json:"len"`
	Sources []mappingPlanSource `json:"sources"`
	Spans   []mappingPlanSpan   `json:"spans"`
}

type mappingPlanSource struct {
	Ino  uint64 `json:"ino"`
	Path string `json:"path"`
}

type mappingPlanSpan struct {
	Off     uint64             `json:"off"`
	Len     uint64             `json:"len"`
	Backing mappingPlanBacking `json:"backing"`
}

type mappingPlanBacking struct {
	Kind        string `json:"kind"`
	Path        string `json:"path,omitempty"`
	FileOffset  uint64 `json:"file_offset"`
	SourceIndex int    `json:"source_index"`
	SourceIno   uint64 `json:"source_ino"`
}

func cmdGetMappingPlan() *cli.Command {
	return &cli.Command{
		Name:      "get-mapping-plan",
		Action:    getMappingPlan,
		Category:  "INSPECTOR",
		Usage:     "Build a patchwork mmap plan for a cloned file",
		ArgsUsage: "PATH",
		Flags: []cli.Flag{
			&cli.Uint64Flag{
				Name:  "offset",
				Usage: "range start offset in bytes",
			},
			&cli.Uint64Flag{
				Name:     "length",
				Usage:    "range length in bytes",
				Required: true,
			},
		},
	}
}

func getMappingPlan(ctx *cli.Context) error {
	setup0(ctx, 1, 1)
	length := ctx.Uint64("length")
	if length == 0 {
		return fmt.Errorf("--length must be greater than 0")
	}
	target, err := filepath.Abs(ctx.Args().First())
	if err != nil {
		return fmt.Errorf("abs target: %w", err)
	}
	targetIno, err := utils.GetFileInode(target)
	if err != nil {
		return fmt.Errorf("lookup inode for %q: %w", target, err)
	}
	mountpoint, err := findJuiceFSMountpoint(target)
	if err != nil {
		return err
	}
	resp, err := getMappingPlanRPC(mountpoint, vfs.Ino(targetIno), ctx.Uint64("offset"), length)
	if err != nil {
		return err
	}
	arenaPath := resp.ArenaPath
	if !filepath.IsAbs(arenaPath) {
		arenaPath = filepath.Join(mountpoint, arenaPath)
	}
	plan := mappingPlanResponse{
		Target: target,
		Offset: ctx.Uint64("offset"),
		Len:    length,
		Sources: []mappingPlanSource{{
			Ino:  uint64(resp.ArenaIno),
			Path: arenaPath,
		}, {
			Ino:  uint64(targetIno),
			Path: target,
		}},
	}
	for _, span := range resp.Spans {
		out := mappingPlanSpan{Off: span.Off, Len: span.Len}
		switch span.SourceIndex {
		case -1:
			out.Backing = mappingPlanBacking{Kind: "zero"}
		case 0:
			out.Backing = mappingPlanBacking{
				Kind:        "file",
				Path:        arenaPath,
				FileOffset:  span.SourceOff,
				SourceIndex: 0,
				SourceIno:   uint64(resp.ArenaIno),
			}
		case 1:
			out.Backing = mappingPlanBacking{
				Kind:        "file",
				Path:        target,
				FileOffset:  span.SourceOff,
				SourceIndex: 1,
				SourceIno:   targetIno,
			}
		default:
			return fmt.Errorf("mapping plan returned unsupported source index %d", span.SourceIndex)
		}
		plan.Spans = append(plan.Spans, out)
	}
	data, err := json.MarshalIndent(plan, "", "  ")
	if err != nil {
		return err
	}
	fmt.Println(string(data))
	return nil
}

func getMappingPlanRPC(controllerDir string, target vfs.Ino, off, length uint64) (*vfs.MappingPlanResponse, error) {
	controller, err := openController(controllerDir)
	if err != nil {
		return nil, fmt.Errorf("open control file for %q: %w", controllerDir, err)
	}
	defer controller.Close()
	payload := encodeMappingPlanControlRequest(target, off, length)
	wb := utils.NewBuffer(uint32(8 + len(payload)))
	wb.Put32(meta.GetMappingPlan)
	wb.Put32(uint32(len(payload)))
	wb.Put(payload)
	if _, err = controller.Write(wb.Bytes()); err != nil {
		return nil, fmt.Errorf("write mapping plan request: %w", err)
	}
	data, errno := readProgress(controller, func(uint64, uint64) {})
	if errno != 0 {
		return nil, errno
	}
	var resp vfs.MappingPlanResponse
	if err = json.Unmarshal(data, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

func encodeMappingPlanControlRequest(target vfs.Ino, off, length uint64) []byte {
	w := utils.NewBuffer(24)
	w.Put64(uint64(target))
	w.Put64(off)
	w.Put64(length)
	return w.Bytes()
}

func findJuiceFSMountpoint(path string) (string, error) {
	cur := path
	if fi, err := os.Stat(cur); err == nil && !fi.IsDir() {
		cur = filepath.Dir(cur)
	}
	for {
		ino, err := utils.GetFileInode(cur)
		if err != nil {
			return "", fmt.Errorf("lookup inode for %q: %w", cur, err)
		}
		if ino == uint64(meta.RootInode) {
			return cur, nil
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return "", fmt.Errorf("%q is not inside a mounted JuiceFS tree", path)
		}
		cur = parent
	}
}
