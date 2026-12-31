package main

import (
	"bufio"
	"bytes"
	"os"
	"strconv"
)

// seckill_orders.id is VARCHAR(32) ASCII. Fixed-size records avoid keeping
// millions of individual JSON strings live while waiting for the last reply.
type requestResult struct {
	outcome responseOutcome
	orderID [32]byte
}

var outcomeNames = [outcomeCount]string{
	dropped: "dropped", accepted: "accepted", soldOut: "soldOut", duplicate: "duplicate",
	backpressure: "backpressure", otherRejection: "otherRejected", timedOut: "timeouts", systemError: "errors",
}

func (p *requestPlan) writeLog(path string, results []requestResult, acceptedOnly bool) (err error) {
	file, err := os.Create(path)
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := file.Close(); err == nil {
			err = closeErr
		}
	}()
	out := bufio.NewWriterSize(file, 64*1024)
	if !acceptedOnly {
		if _, err := out.WriteString("stage\tsequence\tvoucher_id\tuser_id\toutcome\torder_id\n"); err != nil {
			return err
		}
	}

	row := make([]byte, 0, 128)
	for i, slot := range p.slots {
		result := &results[i]
		if acceptedOnly && result.outcome != accepted {
			continue
		}
		id := bytes.TrimRight(result.orderID[:], "\x00")
		row = row[:0]
		if acceptedOnly {
			row = append(row, id...)
		} else {
			row = strconv.AppendUint(row, uint64(slot.stage), 10)
			row = strconv.AppendUint(append(row, '\t'), uint64(slot.sequence), 10)
		}
		row = strconv.AppendUint(append(row, '\t'), p.vouchers[slot.voucherIndex].id, 10)
		row = strconv.AppendUint(append(row, '\t'), uint64(slot.userID), 10)
		if !acceptedOnly {
			row = append(row, '\t')
			row = append(row, outcomeNames[result.outcome]...)
			row = append(row, '\t')
			if result.outcome.hasOrderID() {
				row = append(row, id...)
			}
		}
		if _, err := out.Write(append(row, '\n')); err != nil {
			return err
		}
	}
	return out.Flush()
}
