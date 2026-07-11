// The apply entrypoint and its fixed order: checkpoint writes first, then
// role ConfigMaps, then workload drift, then status. Executes the Decision
// as given — never re-picks hosts, never changes apply modes.
package apply
