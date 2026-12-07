package core

import (
	"encoding/json"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/Chaintable/pipeline/leader"
	"github.com/Chaintable/pipeline/processor"
	"github.com/Chaintable/pipeline/tracer"
	ptypes "github.com/Chaintable/pipeline/types"
	pipelineutil "github.com/Chaintable/pipeline/util"
	"github.com/ava-labs/avalanchego/graft/subnet-evm/consensus/dummy"
	"github.com/ava-labs/avalanchego/graft/subnet-evm/core/tracing"
	"github.com/ava-labs/avalanchego/graft/subnet-evm/params"
	_ "github.com/ava-labs/avalanchego/graft/subnet-evm/precompile/registry"
	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/rawdb"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/core/vm"
	"github.com/ava-labs/libevm/crypto"
	"github.com/stretchr/testify/require"
)

// Replay a synthetic chain from genesis and capture the actual Pipeline output
// files locally, without connecting to Kafka or S3.
func TestPipelineReplaySyntheticChainFromGenesis(t *testing.T) {
	key, err := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	require.NoError(t, err)
	sender := crypto.PubkeyToAddress(key.PublicKey)
	recipient := common.HexToAddress("0x1000000000000000000000000000000000000001")

	config := params.Copy(params.TestChainConfig)
	genesis := &Genesis{
		Config:   &config,
		GasLimit: params.GetExtra(&config).FeeConfig.GasLimit.Uint64(),
		Alloc: types.GenesisAlloc{
			sender: {Balance: new(big.Int).Exp(big.NewInt(10), big.NewInt(24), nil)},
		},
	}
	_, blocks, _, err := GenerateChainWithGenesis(genesis, dummy.NewFaker(), 3, 10, func(_ int, gen *BlockGen) {
		gen.SetCoinbase(common.HexToAddress("0x0100000000000000000000000000000000000000"))
		baseFee := gen.BaseFee()
		feeCap := new(big.Int).Add(new(big.Int).Mul(baseFee, big.NewInt(2)), big.NewInt(1_000_000_000))
		tx := types.NewTx(&types.DynamicFeeTx{
			ChainID:   config.ChainID,
			Nonce:     gen.TxNonce(sender),
			GasTipCap: big.NewInt(1_000_000_000), GasFeeCap: feeCap,
			Gas: 21_000, To: &recipient, Value: big.NewInt(100),
		})
		tx, err = types.SignTx(tx, types.LatestSigner(&config), key)
		require.NoError(t, err)
		gen.AddTx(tx)
	})
	require.NoError(t, err)
	require.Len(t, blocks, 3)

	oldNodePusher, oldChainTablePusher := tracer.NodeXPusher, tracer.ChainTableBucketPusher
	oldBlockCtx, oldChainID, oldVersion := tracer.BlockCtx, tracer.BizChainID, tracer.Version
	oldLeader := leader.GlobalManager
	t.Cleanup(func() {
		tracer.NodeXPusher, tracer.ChainTableBucketPusher = oldNodePusher, oldChainTablePusher
		tracer.BlockCtx, tracer.BizChainID, tracer.Version = oldBlockCtx, oldChainID, oldVersion
		leader.GlobalManager = oldLeader
	})
	leader.GlobalManager = nil
	tracer.BizChainID, tracer.Version = "synthetic-apertum", "test"

	makeLocalPusher := func(bucket string) *processor.PushProcessor {
		dir := filepath.Join(t.TempDir(), bucket)
		require.NoError(t, os.MkdirAll(dir, 0o755))
		return &processor.PushProcessor{
			Bucket: bucket, S3TempDir: dir, S3DataCh: make(chan *processor.DataFile, 32),
		}
	}
	tracer.NodeXPusher = makeLocalPusher("nodex")
	tracer.ChainTableBucketPusher = makeLocalPusher("chain-table")
	pipelineTracer := &tracer.PipelineTracer{}
	bc, err := NewBlockChain(rawdb.NewMemoryDatabase(), archiveConfig, genesis, dummy.NewFaker(), vm.Config{}, common.Hash{}, false)
	require.NoError(t, err)
	t.Cleanup(bc.Stop)
	bc.vmConfig.Tracer = pipelineTracer
	bc.hooks = &tracing.Hooks{
		OnBlockStart: pipelineTracer.OnBlockStart,
		OnBlockEnd:   pipelineTracer.OnBlockEnd,
	}

	_, err = bc.InsertChain(blocks)
	require.NoError(t, err)
	require.Equal(t, uint64(len(blocks)), bc.CurrentBlock().Number.Uint64())
	state, err := bc.State()
	require.NoError(t, err)
	require.Equal(t, big.NewInt(300), state.GetBalance(recipient).ToBig())

	// Changed-state blocks produce a header, state diff, block file, and validation file.
	localFiles := make(map[string]*processor.DataFile)
	for _, pusher := range []*processor.PushProcessor{tracer.NodeXPusher, tracer.ChainTableBucketPusher} {
		for len(pusher.S3DataCh) > 0 {
			file := <-pusher.S3DataCh
			localFiles[pusher.Bucket+":"+file.S3key] = file
		}
	}
	require.Len(t, localFiles, len(blocks)*4)
	seenBlockFiles := 0
	seenValidations := 0
	seenHeaders := 0
	seenStateDiffs := 0
	for _, file := range localFiles {
		require.NotEmpty(t, file.Data)
		switch file.Kind {
		case "block_file":
			var blockFile ptypes.BlockFile
			require.NoError(t, pipelineutil.DecodeFromGzipJson(file.Data, &blockFile))
			require.Len(t, blockFile.Txs, 1)
			require.NotEmpty(t, blockFile.Txs[0].ID)
			require.NotEmpty(t, blockFile.Block.ID)
			require.Contains(t, file.S3key, blockFile.Block.ID)
			seenBlockFiles++
		case "block_file_validation":
			var validation ptypes.BlockValidation
			require.NoError(t, pipelineutil.DecodeFromGzipJson(file.Data, &validation))
			require.Equal(t, 1, validation.TxsCount)
			require.NotZero(t, validation.ValidationHash)
			seenValidations++
		case "block_header":
			require.True(t, strings.HasSuffix(file.S3key, "/block"))
			var header ptypes.Header
			require.NoError(t, pipelineutil.DecodeFromGzipJson(file.Data, &header))
			require.Contains(t, file.S3key, header.Hash.Hex())
			seenHeaders++
		case "state_diff":
			require.True(t, strings.HasSuffix(file.S3key, "/stateDiff"))
			var stateDiff ptypes.BlockStorageDiff
			require.NoError(t, pipelineutil.DecodeFromRlp(file.Data, &stateDiff))
			require.Contains(t, file.S3key, stateDiff.Hash.Hex())
			require.NotEmpty(t, stateDiff.NewAccounts)
			seenStateDiffs++
		default:
			t.Fatalf("unexpected pipeline output kind %q", file.Kind)
		}
	}
	require.Equal(t, len(blocks), seenBlockFiles)
	require.Equal(t, len(blocks), seenValidations)
	require.Equal(t, len(blocks), seenHeaders)
	require.Equal(t, len(blocks), seenStateDiffs)
}

// Empty-state blocks must be emitted even without a leader or Kafka pusher.
// Replaying an accepted block must execute the same block/commit hooks.
func TestPipelineEmptyStateCommit(t *testing.T) {
	config := params.Copy(params.TestChainConfig)
	genesis := &Genesis{
		Config:   &config,
		GasLimit: params.GetExtra(&config).FeeConfig.GasLimit.Uint64(),
	}
	_, blocks, _, err := GenerateChainWithGenesis(genesis, dummy.NewFaker(), 2, 10, func(_ int, block *BlockGen) {
		block.SetCoinbase(common.HexToAddress("0x0100000000000000000000000000000000000000"))
	})
	require.NoError(t, err)
	bc, err := NewBlockChain(rawdb.NewMemoryDatabase(), archiveConfig, genesis, dummy.NewFaker(), vm.Config{}, common.Hash{}, false)
	require.NoError(t, err)
	t.Cleanup(bc.Stop)
	var starts, commits []uint64
	var lifecycle []string
	var current uint64
	bc.hooks = &tracing.Hooks{
		OnBlockStart: func(block *types.Block) {
			lifecycle = append(lifecycle, "start")
			current = block.NumberU64()
			starts = append(starts, current)
		},
		OnBlockEnd: func(error) {
			lifecycle = append(lifecycle, "end")
		},
		OnCommit: func(origin, root common.Hash, _ map[common.Hash]struct{}, _ map[common.Hash][]byte, _ map[common.Address][]byte, _ map[common.Hash]map[common.Hash][]byte, _ map[common.Address]map[common.Hash][]byte, _ map[common.Hash][]byte) {
			require.Equal(t, origin, root)
			lifecycle = append(lifecycle, "commit")
			commits = append(commits, current)
		},
	}
	_, err = bc.InsertChain(blocks)
	require.NoError(t, err)
	require.Equal(t, []uint64{1, 2}, starts)
	require.Equal(t, starts, commits)
	require.Equal(t, []string{"start", "commit", "end", "start", "commit", "end"}, lifecycle)
	_, err = bc.reprocessBlock(bc.Genesis(), blocks[0])
	require.NoError(t, err)
	require.Equal(t, []uint64{1, 2, 1}, starts)
	require.Equal(t, starts, commits)
	require.Equal(t, []string{"start", "commit", "end", "start", "commit", "end", "start", "commit", "end"}, lifecycle)
}

// Invalid consensus transactions return their original error; they have no
// receipt and must not reach the pipeline's receipt conversion.
func TestPipelineInvalidTransaction(t *testing.T) {
	config := params.Copy(params.TestChainConfig)
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	from := crypto.PubkeyToAddress(key.PublicKey)
	genesis := &Genesis{
		Config:   &config,
		GasLimit: params.GetExtra(&config).FeeConfig.GasLimit.Uint64(),
		Alloc:    types.GenesisAlloc{from: {Balance: new(big.Int).Exp(big.NewInt(10), big.NewInt(20), nil)}},
	}
	bc, err := NewBlockChain(rawdb.NewMemoryDatabase(), archiveConfig, genesis, dummy.NewFullFaker(), vm.Config{}, common.Hash{}, false)
	require.NoError(t, err)
	t.Cleanup(bc.Stop)
	header := &types.Header{
		Number: big.NewInt(1), ParentHash: bc.Genesis().Hash(),
		GasLimit: genesis.GasLimit, BaseFee: big.NewInt(25_000_000_000),
	}
	tx, err := types.SignTx(types.NewTransaction(100, common.Address{1}, big.NewInt(0), 21000, header.BaseFee, nil), types.LatestSigner(&config), key)
	require.NoError(t, err)
	block := types.NewBlockWithHeader(header).WithBody(types.Body{Transactions: []*types.Transaction{tx}})
	state, err := bc.State()
	require.NoError(t, err)
	pipelineTracer := &tracer.PipelineTracer{}
	pipelineTracer.OnBlockStart(block)
	defer func() { tracer.BlockCtx = nil }()
	_, _, _, err = bc.processor.Process(block, bc.Genesis().Header(), state, vm.Config{Tracer: pipelineTracer})
	require.ErrorContains(t, err, "nonce too high")
	require.Empty(t, tracer.BlockCtx.BlockFile.Txs)
}

func TestPipelineApertumGenesisIncludesActivatedPrecompiles(t *testing.T) {
	config := params.Copy(params.TestChainConfig)
	config.ChainID = big.NewInt(2786)
	raw, err := json.Marshal(params.GetExtra(&config))
	require.NoError(t, err)
	var fields map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(raw, &fields))
	admin := common.HexToAddress("0x1234")
	minted := common.HexToAddress("0x5678")
	allow := json.RawMessage(`{"blockTimestamp":0,"adminAddresses":["` + admin.Hex() + `"]}`)
	fields["contractNativeMinterConfig"] = json.RawMessage(`{"blockTimestamp":0,"adminAddresses":["` + admin.Hex() + `"],"initialMint":{"` + minted.Hex() + `":"0x19"}}`)
	fields["feeManagerConfig"] = allow
	fields["rewardManagerConfig"] = allow
	fields["warpConfig"] = json.RawMessage(`{"blockTimestamp":0,"quorumNumerator":67,"requirePrimaryNetworkSigners":true}`)
	raw, err = json.Marshal(fields)
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(raw, params.GetExtra(&config)))
	contract := common.HexToAddress("0xabcdef")
	g := &Genesis{
		Config: &config, GasLimit: params.GetExtra(&config).FeeConfig.GasLimit.Uint64(),
		Alloc: types.GenesisAlloc{
			admin: {Balance: big.NewInt(100)},
			contract: {Balance: big.NewInt(3), Nonce: 7, Code: []byte{0x60, 0x01, 0x00},
				Storage: map[common.Hash]common.Hash{common.HexToHash("0x1"): common.HexToHash("0x2")}},
		},
	}
	alloc, err := pipelineGenesisAlloc(g, g.ToBlock().Root())
	require.NoError(t, err)
	require.Equal(t, big.NewInt(25), alloc[minted].Balance)
	require.Equal(t, big.NewInt(100), alloc[admin].Balance)
	require.Equal(t, g.Alloc[contract], alloc[contract])
	for _, suffix := range []byte{1, 3, 4, 5} {
		var address common.Address
		address[0], address[19] = 2, suffix
		require.Contains(t, alloc, address)
		require.Equal(t, uint64(1), alloc[address].Nonce, address.Hex())
		require.NotEmpty(t, alloc[address].Code, address.Hex())
	}
	feeManager := common.HexToAddress("0x0200000000000000000000000000000000000003")
	require.NotEmpty(t, alloc[feeManager].Storage)
	require.Len(t, g.Alloc, 2, "must not mutate the consensus genesis input")
	_, err = pipelineGenesisAlloc(g, common.Hash{})
	require.ErrorContains(t, err, "genesis root mismatch")
	// Existing chains keep the exact original allocation semantics.
	config.ChainID = big.NewInt(1)
	unchanged, err := pipelineGenesisAlloc(g, common.Hash{})
	require.NoError(t, err)
	require.Equal(t, g.Alloc, unchanged)
}

// Export a supplied real genesis through the actual Pipeline serializer without
// running a node or publishing to Kafka/S3. Used by local Leafage acceptance.
func TestPipelineExportApertumGenesisFixture(t *testing.T) {
	input := os.Getenv("APERTUM_GENESIS_FIXTURE")
	if input == "" {
		t.Skip("set APERTUM_GENESIS_FIXTURE, APERTUM_CHAIN_CONFIG_FIXTURE, and APERTUM_GENESIS_OUTPUT for real genesis acceptance")
	}
	output := os.Getenv("APERTUM_GENESIS_OUTPUT")
	require.NotEmpty(t, output)
	chainConfigPath := os.Getenv("APERTUM_CHAIN_CONFIG_FIXTURE")
	require.NotEmpty(t, chainConfigPath)
	raw, err := os.ReadFile(input)
	require.NoError(t, err)
	var g Genesis
	require.NoError(t, json.Unmarshal(raw, &g))
	// Apertum's published genesis omits network upgrade defaults that the VM
	// applies before building its genesis block. Use the independently captured
	// effective chain config so this fixture produces the node's canonical root.
	chainConfigRaw, err := os.ReadFile(chainConfigPath)
	require.NoError(t, err)
	var chainConfigEnvelope struct {
		Result json.RawMessage `json:"result"`
	}
	require.NoError(t, json.Unmarshal(chainConfigRaw, &chainConfigEnvelope))
	require.NoError(t, json.Unmarshal(chainConfigEnvelope.Result, params.GetExtra(g.Config)))
	require.NoError(t, params.SetEthUpgrades(g.Config))
	require.Equal(t, big.NewInt(2786), g.Config.ChainID)
	block := g.ToBlock()
	require.Equal(t, common.HexToHash("0x3ed9cbe27a314885aef941b310909d10843f1103ad78a201f797566674eca24f"), block.Hash())
	alloc, err := pipelineGenesisAlloc(&g, block.Root())
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(output, 0o755))
	oldNode, oldChain := tracer.NodeXPusher, tracer.ChainTableBucketPusher
	oldChainID, oldVersion, oldLeader := tracer.BizChainID, tracer.Version, leader.GlobalManager
	t.Cleanup(func() {
		tracer.NodeXPusher, tracer.ChainTableBucketPusher = oldNode, oldChain
		tracer.BizChainID, tracer.Version, leader.GlobalManager = oldChainID, oldVersion, oldLeader
	})
	leader.GlobalManager = &leader.Manager{ManualMode: true, IsManualBackup: true}
	tracer.BizChainID, tracer.Version = "2786", "c35ce4a5"
	pushers := []*processor.PushProcessor{}
	for _, bucket := range []string{"apertum-smoke-node-x", "apertum-smoke-chain"} {
		pushers = append(pushers, &processor.PushProcessor{
			Bucket: bucket, S3TempDir: t.TempDir(), S3DataCh: make(chan *processor.DataFile, 8),
		})
	}
	tracer.NodeXPusher, tracer.ChainTableBucketPusher = pushers[0], pushers[1]
	(&tracer.PipelineTracer{}).OnGenesisBlock(block, alloc)
	manifest := []map[string]string{}
	var exportedBlockFile *ptypes.BlockFile
	var exportedStateDiff *ptypes.BlockStorageDiff
	for _, pusher := range pushers {
		for len(pusher.S3DataCh) > 0 {
			file := <-pusher.S3DataCh
			switch file.Kind {
			case "block_file":
				exportedBlockFile = new(ptypes.BlockFile)
				require.NoError(t, pipelineutil.DecodeFromGzipJson(file.Data, exportedBlockFile))
			case "state_diff":
				exportedStateDiff = new(ptypes.BlockStorageDiff)
				require.NoError(t, pipelineutil.DecodeFromRlp(file.Data, exportedStateDiff))
			case "block_header":
				var header ptypes.Header
				require.NoError(t, pipelineutil.DecodeFromGzipJson(file.Data, &header))
				require.Equal(t, block.Hash(), header.Hash)
				require.Equal(t, uint64(0), header.Number.ToInt().Uint64())
			case "block_file_validation":
				var validation ptypes.BlockValidation
				require.NoError(t, pipelineutil.DecodeFromGzipJson(file.Data, &validation))
				require.NotZero(t, validation.ValidationHash)
			default:
				t.Fatalf("unexpected Pipeline output kind %q", file.Kind)
			}
			name := pusher.Bucket + "-" + strings.ReplaceAll(file.S3key, "/", "-")
			require.NoError(t, os.WriteFile(filepath.Join(output, name), file.Data, 0o644))
			manifest = append(manifest, map[string]string{"bucket": pusher.Bucket, "key": file.S3key, "kind": file.Kind, "file": name})
		}
	}
	require.Len(t, manifest, 4)
	require.NotNil(t, exportedBlockFile)
	require.NotNil(t, exportedStateDiff)
	require.Equal(t, block.Root(), exportedStateDiff.Hash)
	require.Equal(t, types.EmptyRootHash, exportedStateDiff.ParentHash)
	require.Len(t, exportedStateDiff.NewAccounts, len(alloc))
	require.Len(t, exportedBlockFile.Txs, len(exportedBlockFile.Traces))

	// Match the document's deterministic allocation order, then put the E-address
	// record last. Every synthetic ID must be a valid bytes32 and every trace must
	// refer to the corresponding synthetic transaction.
	addresses := make([]common.Address, 0, len(alloc))
	for address := range alloc {
		addresses = append(addresses, address)
	}
	sort.Slice(addresses, func(i, j int) bool { return addresses[i].Hex() < addresses[j].Hex() })
	expectedIDs := make([]string, 0, len(exportedBlockFile.Txs))
	for _, address := range addresses {
		account := alloc[address]
		addressLower := strings.ToLower(address.Hex())
		if account.Balance != nil && account.Balance.Sign() > 0 {
			expectedIDs = append(expectedIDs, fmt.Sprintf("0xgenesis01%013d%s", 0, addressLower))
		}
		if len(account.Code) > 0 {
			expectedIDs = append(expectedIDs, fmt.Sprintf("0xgenesis02%013d%s", 0, addressLower))
		}
	}
	expectedIDs = append(expectedIDs, fmt.Sprintf("0xgenesis03%013d%s", 0, "0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"))
	actualIDs := make([]string, 0, len(exportedBlockFile.Txs))
	for i, tx := range exportedBlockFile.Txs {
		actualIDs = append(actualIDs, tx.ID)
		require.Len(t, tx.ID, 66, "transaction %d id %q must match Pipeline's synthetic genesis ID format", i, tx.ID)
		require.True(t, strings.HasPrefix(tx.ID, "0xgenesis"), "transaction %d id %q must use Pipeline's synthetic genesis prefix", i, tx.ID)
		require.Equal(t, int64(i), tx.TransactionIndex)
		require.Equal(t, tx.ID, exportedBlockFile.Traces[i].TxID)
		require.Equal(t, pipelineutil.ToHash([]string{tx.ID, "", "0"}), exportedBlockFile.Traces[i].ID)
	}
	require.Equal(t, expectedIDs, actualIDs)
	require.Equal(t, "0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee", strings.ToLower(exportedBlockFile.Txs[len(exportedBlockFile.Txs)-1].To))
	raw, err = json.MarshalIndent(manifest, "", "  ")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(output, "manifest.json"), raw, 0o644))
}
