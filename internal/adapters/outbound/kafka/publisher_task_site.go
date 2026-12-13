package kafka

import "github.com/claudioed/fulfillment-execution/internal/domain/task"

// completedTaskSite resolves TaskCompleted.data.site_id (ADR 0070) from what
// the loaded Task already knows, first match wins:
//
//  1. the order site (ADR 0065: WorkReleased.site_id kept on order work, PACK
//     inherits it from PICK);
//  2. the placement site (the pick plan's site, or the site segment of the
//     planned RELOCATE / REPLENISH bin);
//  3. the transfer block's site.
//
// A candidate that does not satisfy ^[A-Z0-9]+$ (task.ParseOrderSite) is
// dropped and the next one is tried; "" means no site and the field is
// omitted. The site is never derived from a task id, a work unit id or a bin
// prefix: only the explicit site fields above count. The order-before-
// placement priority is a decision the owner can flip in this one function.
func completedTaskSite(t *task.Task) string {
	if t == nil {
		return ""
	}
	candidates := []string{t.OrderSiteId()}
	if pl, ok := t.Placement(); ok {
		candidates = append(candidates, pl.SiteId)
	}
	if tr := t.Transfer(); tr != nil {
		candidates = append(candidates, tr.SiteId)
	}
	for _, c := range candidates {
		if site, err := task.ParseOrderSite(c); err == nil && site != "" {
			return site
		}
	}
	return ""
}
