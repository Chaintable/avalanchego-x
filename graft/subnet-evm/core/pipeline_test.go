package core

import (
	"math/big"
	"os"
	"path/filepath"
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
