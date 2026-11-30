package bptree

import (
	"bytes"
	"encoding/binary"
	"fmt"

	"github.com/oryankibandi/baobab/pkg/buffermanager"
	pgr "github.com/oryankibandi/baobab/pkg/pager"
)

type Bound struct {
	key       []byte
	inclusive bool
}

// cursor is used to iterate through the tree in range scans
type Cursor struct {
	NodePid    uint32
	Index      uint32
	UpperBound Bound
	LowerBound Bound
	cache      *buffermanager.BufferManager
}

type RangeScanItem struct {
	key     []byte
	val     []byte
	hasNext bool
	hasPrev bool
}

// Next iterates over the cursor and retrieves the next item and advance the cursor
// if no item is found key and value are set to nil
// when cursor reaches to end if iteration - no next node - ri's hasNext field is set to false
func (c *Cursor) Next() (ri RangeScanItem, e error) {
	// 1. Retrieve  page from cache
	// 2. get key at current index.
	// 3. check if curr index is the last item, if so get next node to the right, pin it and update nodepid and index. Also unpin prev node
	// 4. Update cursor's nodepid and index
	currNode, _, err := c.cache.Get(c.NodePid)
	if err != nil {
		return RangeScanItem{}, err
	}
	currNode.Acquire(true)

	nodeBuff, _, err := currNode.RawBufferSlice()
	if err != nil {
		currNode.Release(true)
		return RangeScanItem{}, err
	}

	itemCount := binary.LittleEndian.Uint32((*nodeBuff)[17:21])
	if c.Index >= itemCount {
		currNode.Release(true)
		return RangeScanItem{}, BTreeError{Message: fmt.Sprintf("Invalid index. Index %d is greater than node's item count of: %d", c.Index, itemCount)}
	}

	off := binary.LittleEndian.Uint32((*nodeBuff)[pgr.HEADER_SIZE_BYTES+(c.Index*pgr.CELL_POINTER_SIZE_BYTE)+1 : pgr.HEADER_SIZE_BYTES+(c.Index*pgr.CELL_POINTER_SIZE_BYTE)+pgr.CELL_POINTER_SIZE_BYTE])
	kSize := binary.LittleEndian.Uint32((*nodeBuff)[off+1 : off+5])
	vSize := binary.LittleEndian.Uint32((*nodeBuff)[off+5 : off+9])

	item := RangeScanItem{}
	item.key = make([]byte, kSize)
	item.val = make([]byte, vSize)
	copy(item.key, (*nodeBuff)[13:13+kSize])
	copy(item.val, (*nodeBuff)[13+kSize:13+kSize+vSize])

	// check if current key has crossed upper bound, do not update cursor
	if bytes.Compare(c.UpperBound.key, item.key) == -1 {
		return RangeScanItem{}, nil
	}

	if c.Index == itemCount-1 {
		// last item in this node, retrieve next node
		nextNodePid := binary.LittleEndian.Uint32((*nodeBuff)[43:47])
		if nextNodePid == 0 {
			fmt.Printf("No next node")
			item.hasNext = false
		} else {
			nextNode, _, err := c.cache.Get(nextNodePid)
			if err != nil {
				return RangeScanItem{}, err
			}

			nextNode.Acquire(true)
			nextNodeBuff, _, err := currNode.RawBufferSlice()
			if err != nil {
				nextNode.Release(true)
				nextNode.Unreference()
				return RangeScanItem{}, err
			}

			if itemC := binary.LittleEndian.Uint32((*nextNodeBuff)[17:21]); itemC == 0 {
				panic(fmt.Sprintf("Next Node: %d has no items", nextNodePid))
			}

			c.NodePid = nextNodePid
			c.Index = 0
			item.hasNext = true

			currNode.Release(true)
			currNode.Unreference()
		}
	} else {
		// advance cursor to next index
		c.Index += 1
		item.hasNext = true
	}

	return item, nil
}

// Prev iterates over the cursor and retrieves the next item and advance the cursor
// if no item is found key and value are set to nil
// when cursor reaches to start of iteration - no prev node - ri's hasPrev field is set to false
func (c *Cursor) Prev() (ri RangeScanItem, e error) {
	currNode, _, err := c.cache.Get(c.NodePid)
	if err != nil {
		return RangeScanItem{}, err
	}
	currNode.Acquire(true)

	nodeBuff, _, err := currNode.RawBufferSlice()
	if err != nil {
		currNode.Release(true)
		return RangeScanItem{}, err
	}

	itemCount := binary.LittleEndian.Uint32((*nodeBuff)[17:21])
	if c.Index >= itemCount {
		currNode.Release(true)
		return RangeScanItem{}, BTreeError{Message: fmt.Sprintf("Invalid index. Index %d is greater than node's item count of: %d", c.Index, itemCount)}
	}

	off := binary.LittleEndian.Uint32((*nodeBuff)[pgr.HEADER_SIZE_BYTES+(c.Index*pgr.CELL_POINTER_SIZE_BYTE)+1 : pgr.HEADER_SIZE_BYTES+(c.Index*pgr.CELL_POINTER_SIZE_BYTE)+pgr.CELL_POINTER_SIZE_BYTE])
	kSize := binary.LittleEndian.Uint32((*nodeBuff)[off+1 : off+5])
	vSize := binary.LittleEndian.Uint32((*nodeBuff)[off+5 : off+9])

	item := RangeScanItem{}
	item.key = make([]byte, kSize)
	item.val = make([]byte, vSize)
	copy(item.key, (*nodeBuff)[13:13+kSize])
	copy(item.val, (*nodeBuff)[13+kSize:13+kSize+vSize])

	// check if current key has crossed lower bound, do not update cursor
	if bytes.Compare(c.LowerBound.key, item.key) == 1 {
		return RangeScanItem{}, nil
	}

	if c.Index == 0 {
		// firt item in this node, retrieve prev node
		prevNodePid := binary.LittleEndian.Uint32((*nodeBuff)[47:51])
		if prevNodePid == 0 {
			fmt.Printf("No prev node")
			item.hasNext = false
		} else {
			prevNode, _, err := c.cache.Get(prevNodePid)
			if err != nil {
				return RangeScanItem{}, err
			}

			prevNode.Acquire(true)
			prevNodeBuff, _, err := currNode.RawBufferSlice()
			if err != nil {
				prevNode.Release(true)
				prevNode.Unreference()
				return RangeScanItem{}, err
			}

			itemC := binary.LittleEndian.Uint32((*prevNodeBuff)[17:21])
			if itemC == 0 {
				panic(fmt.Sprintf("Prev Node: %d has no items", prevNodePid))
			}

			c.NodePid = prevNodePid
			c.Index = itemC - 1
			item.hasPrev = true

			currNode.Release(true)
			currNode.Unreference()
		}
	} else {
		// advance cursor to prev index
		c.Index -= 1
		item.hasPrev = true
	}

	return item, nil
}
