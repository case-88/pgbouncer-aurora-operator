// The blue/green scenario: suspicion, confirmation, the jump to the green
// physical target, hold/resume, and the source-return rule. Coordinates
// compare by physical identity, never by raw host strings. Return to the
// source is blocked while EITHER source-0 or RDS metadata says the switch
// is in progress, and allowed only after BOTH confirm completion — as a
// plain reload, never another hold.
package control
