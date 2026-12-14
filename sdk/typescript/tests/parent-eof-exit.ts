/**
 * Preload for spawned test brokers: exit immediately when the parent test runner closes
 * stdin (including `_exit()` in `bun test` or sudden crash), preventing orphan broker processes.
 */
process.stdin.resume();
const exitOnParentClose = () => process.exit(0);
process.stdin.once('end', exitOnParentClose);
process.stdin.once('close', exitOnParentClose);
