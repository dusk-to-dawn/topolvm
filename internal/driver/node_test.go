package driver

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/topolvm/topolvm/pkg/lvmd/proto"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	mountutil "k8s.io/mount-utils"
)

func TestMakeMountOptions(t *testing.T) {
	_, err := makeMountOptions(true, &csi.VolumeCapability_MountVolume{
		MountFlags: []string{"rw"},
	})
	if err == nil {
		t.Fatalf("err should happen")
	}
}

func TestNodePublishBlockVolumeIdempotent(t *testing.T) {
	for _, readOnly := range []bool{false, true} {
		name := "read-write"
		if readOnly {
			name = "read-only"
		}
		t.Run(name, func(t *testing.T) {
			target := filepath.Join(t.TempDir(), "block")
			mounter := mountutil.NewFakeMounter(nil)
			s := &nodeServerNoLocked{mounter: mountutil.SafeFormatAndMount{Interface: mounter}}
			req := &csi.NodePublishVolumeRequest{VolumeId: "volume", TargetPath: target, Readonly: readOnly}
			lv := &proto.LogicalVolume{Path: "/dev/mapper/volume"}
			if err := s.nodePublishBlockVolume(req, lv); err != nil {
				t.Fatal(err)
			}
			for range 3 {
				if err := s.nodePublishBlockVolume(req, lv); err != nil {
					t.Fatal(err)
				}
			}
			if len(mounter.GetLog()) != 1 || len(mounter.MountPoints) != 1 {
				t.Fatalf("repeated publish stacked bind mounts: log=%v, mounts=%v", mounter.GetLog(), mounter.MountPoints)
			}
			mount := mounter.MountPoints[0]
			if mount.Device != lv.GetPath() || !slices.Contains(mount.Opts, "bind") || slices.Contains(mount.Opts, "ro") != readOnly {
				t.Fatalf("unexpected block mount: %+v", mount)
			}
		})
	}
}

func TestNodePublishBlockVolumeMountCheckFailure(t *testing.T) {
	target := filepath.Join(t.TempDir(), "block")
	mounter := mountutil.NewFakeMounter(nil)
	mounter.MountCheckErrors = map[string]error{target: errors.New("mount check failed")}
	s := &nodeServerNoLocked{mounter: mountutil.SafeFormatAndMount{Interface: mounter}}
	err := s.nodePublishBlockVolume(&csi.NodePublishVolumeRequest{VolumeId: "volume", TargetPath: target},
		&proto.LogicalVolume{Path: "/dev/mapper/volume"})
	if status.Code(err) != codes.Internal {
		t.Fatalf("expected Internal for mount check failure, got %v", err)
	}
	if len(mounter.GetLog()) != 0 {
		t.Fatalf("mount attempted after failed check: %v", mounter.GetLog())
	}
	if _, err := os.Stat(target); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("mount check failure touched target: %v", err)
	}
}

func TestIsReadOnlyMount(t *testing.T) {
	for _, tc := range []struct {
		opts []string
		want bool
	}{
		{nil, false},
		{[]string{"nouuid"}, false},
		{[]string{"ro"}, true},
		{[]string{"ro", "nouuid"}, true},
		{[]string{"noatime,ro"}, true},
		{[]string{"ro", "rw"}, false},
		{[]string{"rw,ro"}, true},
		{[]string{"rootcontext=x"}, false},
	} {
		if got := isReadOnlyMount(tc.opts); got != tc.want {
			t.Errorf("isReadOnlyMount(%q) = %v, want %v", tc.opts, got, tc.want)
		}
	}
}

// TestChmodMountedRoot publishes one volume read-only, then read-write: the
// read-only publish must leave the mounted root alone, since chmod on a
// read-only filesystem fails and failed the publish, and the read-write one
// must still make it writable by everyone.
func TestChmodMountedRoot(t *testing.T) {
	for name, req := range map[string]*csi.NodePublishVolumeRequest{
		"the publish's read-only flag": {Readonly: true},
		"a ro mount flag":              {VolumeCapability: &csi.VolumeCapability{AccessType: &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{MountFlags: []string{"ro"}}}}},
	} {
		t.Run(name, func(t *testing.T) {
			root := filepath.Join(t.TempDir(), "mount")
			if err := os.Mkdir(root, 0o755); err != nil {
				t.Fatal(err)
			}
			mode := func() os.FileMode {
				fi, err := os.Stat(root)
				if err != nil {
					t.Fatal(err)
				}
				return fi.Mode()
			}
			before := mode()

			opts, err := makeMountOptions(req.GetReadonly(), mountVolume(req))
			if err != nil {
				t.Fatal(err)
			}
			if err := chmodMountedRoot(root, opts); err != nil {
				t.Fatal(err)
			}
			if got := mode(); got != before {
				t.Errorf("a read-only publish changed the root from %v to %v", before, got)
			}

			opts, err = makeMountOptions(false, &csi.VolumeCapability_MountVolume{FsType: "xfs"})
			if err != nil {
				t.Fatal(err)
			}
			if err := chmodMountedRoot(root, opts); err != nil {
				t.Fatal(err)
			}
			if got, want := mode(), os.ModeDir|os.ModeSetgid|0o777; got != want {
				t.Errorf("a read-write publish left the root at %v, want %v", got, want)
			}
		})
	}
}

func mountVolume(req *csi.NodePublishVolumeRequest) *csi.VolumeCapability_MountVolume {
	if m := req.GetVolumeCapability().GetMount(); m != nil {
		return m
	}
	return &csi.VolumeCapability_MountVolume{}
}
