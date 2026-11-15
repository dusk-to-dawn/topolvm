package runners

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/topolvm/topolvm"
	"github.com/topolvm/topolvm/pkg/lvmd/proto"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	v1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
)

const (
	metricsNamespace = "topolvm"
	// subsystemThinPool is the metrics subsystem for thin pool metrics.
	subsystemThinPool = "thinpool"
	// labelNode is the metrics label for the node name.
	labelNode = "node"
	// labelDeviceClass is the metrics label for the device class name.
	labelDeviceClass = "device_class"

	TypeThick = "thick"
	TypeThin  = "thin"
)

var meLogger = ctrl.Log.WithName("runners").WithName("metrics_exporter")

// While lvmd restarts, its watch ends. The exporter opens it again every
// watchRetryInterval, and gives up when it has not received a report for
// watchRetryTimeout since the watch ended, so that a missing lvmd still
// makes topolvm-node exit.
var (
	watchRetryInterval = time.Second
	watchRetryTimeout  = 60 * time.Second
)

// NodeMetrics is a set of metrics of a TopoLVM Node.
type NodeMetrics struct {
	DataPercent        float64
	MetadataPercent    float64
	FreeBytes          uint64
	SizeBytes          uint64
	ThinPoolSizeBytes  uint64
	OverProvisionBytes uint64
	DeviceClass        string
	DeviceClassType    string
}

// thinPoolMetricsExporter is the subset of metricsExporter corresponding to the deviceclass target
type thinPoolMetricsExporter struct {
	tpSizeBytes      *prometheus.GaugeVec
	dataPercent      *prometheus.GaugeVec
	metadataPercent  *prometheus.GaugeVec
	opAvailableBytes *prometheus.GaugeVec
}

type metricsExporter struct {
	client         client.Client
	nodeName       string
	vgService      proto.VGServiceClient
	availableBytes *prometheus.GaugeVec
	sizeBytes      *prometheus.GaugeVec
	thinPool       *thinPoolMetricsExporter
}

var _ manager.LeaderElectionRunnable = &metricsExporter{}

// NewMetricsExporter creates controller-runtime's manager.Runnable to run
// a metrics exporter for a node.
func NewMetricsExporter(vgServiceClient proto.VGServiceClient, client client.Client, nodeName string) manager.Runnable {
	// metrics available under volumegroup subsystem
	availableBytes := prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace:   metricsNamespace,
		Subsystem:   "volumegroup",
		Name:        "available_bytes",
		Help:        "LVM VG available bytes under lvmd management",
		ConstLabels: prometheus.Labels{labelNode: nodeName},
	}, []string{labelDeviceClass})

	sizeBytes := prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace:   metricsNamespace,
		Subsystem:   "volumegroup",
		Name:        "size_bytes",
		Help:        "LVM VG size bytes under lvmd management",
		ConstLabels: prometheus.Labels{labelNode: nodeName},
	}, []string{labelDeviceClass})

	// metrics available under thinpool subsystem
	tpSizeBytes := prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace:   metricsNamespace,
		Subsystem:   subsystemThinPool,
		Name:        "size_bytes",
		Help:        "LVM VG Thin Pool raw size bytes",
		ConstLabels: prometheus.Labels{labelNode: nodeName},
	}, []string{labelDeviceClass})

	dataPercent := prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace:   metricsNamespace,
		Subsystem:   subsystemThinPool,
		Name:        "data_percent",
		Help:        "LVM VG Thin Pool data usage percent",
		ConstLabels: prometheus.Labels{labelNode: nodeName},
	}, []string{labelDeviceClass})

	metadataPercent := prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace:   metricsNamespace,
		Subsystem:   subsystemThinPool,
		Name:        "metadata_percent",
		Help:        "LVM VG Thin Pool metadata usage percent",
		ConstLabels: prometheus.Labels{labelNode: nodeName},
	}, []string{labelDeviceClass})

	opAvailableBytes := prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace:   metricsNamespace,
		Subsystem:   subsystemThinPool,
		Name:        "overprovisioned_available",
		Help:        "LVM VG Thin Pool bytes available with overprovisioning",
		ConstLabels: prometheus.Labels{labelNode: nodeName},
	}, []string{labelDeviceClass})

	return &metricsExporter{
		client:         client,
		nodeName:       nodeName,
		vgService:      vgServiceClient,
		availableBytes: availableBytes,
		sizeBytes:      sizeBytes,
		thinPool: &thinPoolMetricsExporter{
			tpSizeBytes:      tpSizeBytes,
			dataPercent:      dataPercent,
			metadataPercent:  metadataPercent,
			opAvailableBytes: opAvailableBytes,
		},
	}
}

func (m *metricsExporter) getCollectors() []prometheus.Collector {
	return []prometheus.Collector{
		m.availableBytes,
		m.sizeBytes,
		m.thinPool.tpSizeBytes,
		m.thinPool.dataPercent,
		m.thinPool.metadataPercent,
		m.thinPool.opAvailableBytes,
	}
}

func (m *metricsExporter) registerAll() error {
	for _, c := range m.getCollectors() {
		if err := metrics.Registry.Register(c); err != nil {
			return err
		}
	}
	return nil
}

func (m *metricsExporter) unregisterAll() {
	for _, c := range m.getCollectors() {
		metrics.Registry.Unregister(c)
	}
}

// Start implements controller-runtime's manager.Runnable.
func (m *metricsExporter) Start(ctx context.Context) error {
	if err := m.registerAll(); err != nil {
		return err
	}

	metricsCh := make(chan NodeMetrics)
	go func() {
		for {
			select {
			case <-ctx.Done():
				m.unregisterAll()
				return
			case met := <-metricsCh:

				// metrics for volumegroup subsystem, these are exported from thinpool type as well
				m.availableBytes.WithLabelValues(met.DeviceClass).Set(float64(met.FreeBytes))
				m.sizeBytes.WithLabelValues(met.DeviceClass).Set(float64(met.SizeBytes))

				if met.DeviceClassType == TypeThin {
					// metrics for thinpool subsystem exclusively
					m.thinPool.tpSizeBytes.WithLabelValues(met.DeviceClass).Set(float64(met.ThinPoolSizeBytes))
					m.thinPool.dataPercent.WithLabelValues(met.DeviceClass).Set(met.DataPercent)
					m.thinPool.metadataPercent.WithLabelValues(met.DeviceClass).Set(met.MetadataPercent)
					m.thinPool.opAvailableBytes.WithLabelValues(met.DeviceClass).Set(float64(met.OverProvisionBytes))
				}
			}
		}
	}()

	return m.watch(ctx, metricsCh)
}

// watch keeps lvmd's watch open and applies its reports, until ctx is done or
// the node is being deleted. When the watch ends because lvmd went away, as
// it does whenever lvmd restarts, it opens it again; it returns an error when
// that has not worked for watchRetryTimeout, or on any other error.
func (m *metricsExporter) watch(ctx context.Context, ch chan<- NodeMetrics) error {
	var lostAt time.Time
	attempt := 0
	for {
		received, err := m.watchOnce(ctx, ch)
		switch {
		case ctx.Err() != nil, err == nil:
			return nil
		case !lvmdWentAway(err):
			return err
		}
		if received || lostAt.IsZero() {
			lostAt = time.Now()
			attempt = 0
		}
		attempt++
		if time.Since(lostAt) >= watchRetryTimeout {
			return fmt.Errorf("lvmd's watch did not open again within %v: %w", watchRetryTimeout, err)
		}
		meLogger.Info("lvmd's watch ended, opening it again", "attempt", attempt, "error", err.Error())
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(watchRetryInterval):
		}
	}
}

// lvmdWentAway tells whether err ended a watch because lvmd stopped or could
// not be reached, rather than because of a fault.
func lvmdWentAway(err error) bool {
	if errors.Is(err, io.EOF) {
		return true
	}
	switch status.Code(err) {
	case codes.Unavailable, codes.Canceled:
		return true
	}
	return false
}

// watchOnce opens one watch and applies its reports until it ends. It tells
// whether it received any report.
func (m *metricsExporter) watchOnce(ctx context.Context, ch chan<- NodeMetrics) (bool, error) {
	wc, err := m.vgService.Watch(ctx, &proto.Empty{})
	if err != nil {
		return false, err
	}
	return m.updateNode(ctx, wc, ch)
}

// NeedLeaderElection implements controller-runtime's manager.LeaderElectionRunnable.
func (m *metricsExporter) NeedLeaderElection() bool {
	return false
}

func (m *metricsExporter) updateNode(ctx context.Context, wc proto.VGService_WatchClient, ch chan<- NodeMetrics) (bool, error) {
	received := false
	for {
		res, err := wc.Recv()
		if err != nil {
			return received, err
		}
		received = true

		for _, item := range res.Items {
			if item.ThinPool != nil {
				ch <- NodeMetrics{
					DeviceClass:        item.DeviceClass,
					FreeBytes:          item.FreeBytes,
					SizeBytes:          item.SizeBytes,
					ThinPoolSizeBytes:  item.ThinPool.SizeBytes,
					DataPercent:        item.ThinPool.DataPercent,
					MetadataPercent:    item.ThinPool.MetadataPercent,
					DeviceClassType:    TypeThin,
					OverProvisionBytes: item.ThinPool.OverprovisionBytes,
				}
			} else {
				ch <- NodeMetrics{
					DeviceClass:     item.DeviceClass,
					FreeBytes:       item.FreeBytes,
					SizeBytes:       item.SizeBytes,
					DeviceClassType: TypeThick,
				}
			}
		}

		var nodeMetadata v1.PartialObjectMetadata

		nodeMetadata.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("Node"))
		if err := m.client.Get(ctx, types.NamespacedName{Name: m.nodeName}, &nodeMetadata); err != nil {
			return received, err
		}

		if nodeMetadata.DeletionTimestamp != nil {
			meLogger.Info("node is deleting")
			break
		}
		nodeMetadata2 := nodeMetadata.DeepCopy()

		controllerutil.AddFinalizer(nodeMetadata2, topolvm.GetNodeFinalizer())

		nodeMetadata2.Annotations[topolvm.GetCapacityKeyPrefix()+topolvm.DefaultDeviceClassAnnotationName] = strconv.FormatUint(res.FreeBytes, 10)
		for _, item := range res.Items {
			var freeSize uint64
			if item.ThinPool != nil {
				freeSize = item.ThinPool.OverprovisionBytes
			} else {
				freeSize = item.FreeBytes
			}
			nodeMetadata2.Annotations[topolvm.GetCapacityKeyPrefix()+item.DeviceClass] = strconv.FormatUint(freeSize, 10)
		}
		if err := m.client.Patch(ctx, nodeMetadata2, client.MergeFrom(&nodeMetadata)); err != nil {
			return received, err
		}
	}

	return received, nil
}
