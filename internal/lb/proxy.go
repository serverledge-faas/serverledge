package lb

import (
	"context"
	"log"
	"net/http"
	"sync"

	"github.com/labstack/echo/v4"
	"github.com/labstack/echo/v4/middleware"
	"github.com/serverledge-faas/serverledge/internal/config"
	"github.com/serverledge-faas/serverledge/internal/function"
)

// Values of config.LB_FALLBACK
const (
	fallbackDrop    = "drop"
	fallbackForward = "forward"
)

const (
	targetKey      = "lb.target"      // in the context of echo: the node chosen
	reservationKey = "lb.reservation" // in the context of echo: what the request needs there
)

type reservationCtxKey struct{} // the same, in the context of the HTTP request

// reserve counts a request among those running on its target, until it completes.
func reserve(c echo.Context, target *middleware.ProxyTarget, fun *function.Function) {
	c.Set(reservationKey, NodeMetrics.Reserve(target.Name, fun))
}

func releaseFor(res *http.Response) {
	r, _ := res.Request.Context().Value(reservationCtxKey{}).(*reservation)
	NodeMetrics.Release(r)
}

// newProxy returns the middlewares that forward the requests to the nodes: the first
// chooses the target, or replies itself if there is none; the second is the proxy.
func newProxy(balancer middleware.ProxyBalancer, isAware bool) []echo.MiddlewareFunc {
	fallback := config.GetString(config.LB_FALLBACK, fallbackDrop)
	if fallback != fallbackDrop && fallback != fallbackForward {
		log.Fatalf("%s: unknown value %q (possible: %s, %s)", config.LB_FALLBACK, fallback, fallbackDrop, fallbackForward)
	}
	var forwarding sync.Mutex
	choose := func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c echo.Context) error {
			target := balancer.Next(c)
			if target == nil {
				fun, ok := function.GetFunction(extractFunctionName(c))
				if !ok {
					return c.String(http.StatusNotFound, "Function unknown")
				}
				if fallback == fallbackForward {
					forwarding.Lock() // so that the next request sees this one
					if target = leastBusy(balancer, fun); target != nil {
						reserve(c, target, fun)
					}
					forwarding.Unlock()
				}
				if target == nil {
					log.Printf("No node has enough resources for %s; dropping request", fun)
					return c.String(http.StatusTooManyRequests, "")
				}
			}
			c.Set(targetKey, target)
			if r, ok := c.Get(reservationKey).(*reservation); ok {
				defer NodeMetrics.Release(r) // if there is no response
				c.SetRequest(c.Request().WithContext(context.WithValue(c.Request().Context(), reservationCtxKey{}, r)))
			}
			return next(c)
		}
	}
	return []echo.MiddlewareFunc{choose, middleware.ProxyWithConfig(newProxyConfig(chosenTarget{balancer}, isAware))}
}

// chosenTarget is the balancer of the proxy: the choice has already been made.
type chosenTarget struct{ middleware.ProxyBalancer }

func (chosenTarget) Next(c echo.Context) *middleware.ProxyTarget {
	return c.Get(targetKey).(*middleware.ProxyTarget)
}

// leastBusy returns the node with the most free CPUs among those that could run fun if
// they were idle, or nil.
func leastBusy(balancer middleware.ProxyBalancer, fun *function.Function) *middleware.ProxyTarget {
	var best *middleware.ProxyTarget
	var most float64
	for _, t := range balancer.(interface {
		allTargets() []*middleware.ProxyTarget
	}).allTargets() {
		if arch, _ := t.Meta["arch"].(string); !fun.SupportsArch(arch) || !NodeMetrics.IsLargeEnough(t.Name, fun) {
			continue
		}
		if _, cpu := NodeMetrics.GetFree(t.Name); best == nil || cpu > most {
			best, most = t, cpu
		}
	}
	return best
}
