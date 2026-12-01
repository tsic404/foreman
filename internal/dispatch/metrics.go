package dispatch

// noopMetrics absorbs a nil metrics seam.
type noopMetrics struct{}

func (noopMetrics) TaskClaimed()            {}
func (noopMetrics) TaskTerminal(string)     {}
func (noopMetrics) InflightJobs(int)        {}
func (noopMetrics) DuplicateDispatch()      {}
func (noopMetrics) ClaimError(string)       {}
func (noopMetrics) DeliveryClaim(string)    {}
func (noopMetrics) DeliveryLatency(float64) {}

func orNoopMetrics(m Metrics) Metrics {
	if m == nil {
		return noopMetrics{}
	}
	return m
}
