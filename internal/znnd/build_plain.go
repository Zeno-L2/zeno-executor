//go:build !devnet

package znnd

// DevnetBuild reports whether this binary was built with the devnet
// build tag, which gives it go-zenon's devnet constants. A devnet
// build refuses networkName "mainnet" (CheckBuildNetwork) and
// mainnet's chain (OnNetwork).
const DevnetBuild = false
