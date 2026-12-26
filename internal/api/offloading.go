package api

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"

	"github.com/labstack/echo/v4"
	"github.com/serverledge-faas/serverledge/internal/scheduling"
)

const probabilisticPolicyNotInUse = "The scheduling policy in use is not \"probabilistic\""

// GetOffloadingProbabilities returns the shares of requests that the
// probabilistic scheduling policy keeps and offloads.
func GetOffloadingProbabilities(c echo.Context) error {
	if !scheduling.SharesEnabled() {
		return c.String(http.StatusNotFound, probabilisticPolicyNotInUse)
	}
	return c.JSON(http.StatusOK, scheduling.GetShares())
}

// SetOffloadingProbabilities replaces them, for all the functions.
func SetOffloadingProbabilities(c echo.Context) error {
	if !scheduling.SharesEnabled() {
		return c.String(http.StatusNotFound, probabilisticPolicyNotInUse)
	}
	var update scheduling.SharesUpdate
	decoder := json.NewDecoder(c.Request().Body)
	decoder.DisallowUnknownFields() // e.g. shares by QoS class, not supported
	if err := decoder.Decode(&update); err != nil {
		return c.String(http.StatusBadRequest, fmt.Sprintf("Could not parse request: %v", err))
	}
	if err := scheduling.SetShares(update); err != nil {
		return c.String(http.StatusBadRequest, err.Error())
	}
	return c.JSON(http.StatusOK, scheduling.GetShares())
}

// GetOffloadingObservations returns the recent arrivals and completions, from
// the event number given by the query parameter since.
func GetOffloadingObservations(c echo.Context) error {
	var since uint64
	if s := c.QueryParam("since"); s != "" {
		var err error
		if since, err = strconv.ParseUint(s, 10, 64); err != nil {
			return c.String(http.StatusBadRequest, "Invalid event number")
		}
	}
	observations, ok := scheduling.GetObservations(since)
	if !ok {
		return c.String(http.StatusNotFound, "Observations are not enabled")
	}
	return c.JSON(http.StatusOK, observations)
}
