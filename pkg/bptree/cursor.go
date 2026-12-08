package bptree

import (
	"bytes"
	"encoding/binary"
	"fmt"

	// "github.com/oryankibandi/baobab/pkg/buffermanager"
	// bm "github.com/oryankibandi/baobab/pkg/buffermanager"
	// "github.com/oryankibandi/baobab/pkg/helpers"
	pgr "github.com/oryankibandi/baobab/pkg/pager"
)

type Bound struct {
	Key       []byte
	Inclusive bool
}

// cursor is used to iterate through the tree in range scans
type Cursor struct {
	NodePid    uint32
	Index      uint32
	UpperBound Bound
	LowerBound Bound
	tree       *BpTree
}

type RangeScanItem struct {
	Key     []byte
	Val     []byte
	HasNext bool
	HasPrev bool
}

// Next iterates over the cursor and retrieves the next item and advance the cursor
// if no item is found.Key and value are set to nil
// when cursor reaches to end if iteration - no next node - ri's HasNext field is set to false
func (c *Cursor) Next() (ri RangeScanItem, e error) {
	if c.NodePid == 0 {
		return RangeScanItem{}, BTreeError{Message: "Invalid cursor"}
	}

	currNode, _, err := c.tree.buffermanager.Get(c.NodePid)
	if err != nil {
		return RangeScanItem{}, err
	}

	currNode.Acquire(true)
	defer currNode.Release(true)

	nodeBuff, _, err := currNode.RawBufferSlice()
	if err != nil {
		currNode.Unreference()
		return RangeScanItem{}, err
	}

	itemCount := binary.LittleEndian.Uint32((*nodeBuff)[17:21])
	if c.Index >= itemCount {
		currNode.Unreference()
		return RangeScanItem{}, BTreeError{Message: fmt.Sprintf("Invalid index. Index %d is greater than node's item count of: %d", c.Index, itemCount)}
	}

	off := binary.LittleEndian.Uint32((*nodeBuff)[pgr.HEADER_SIZE_BYTES+(c.Index*pgr.CELL_POINTER_SIZE_BYTE)+1 : pgr.HEADER_SIZE_BYTES+(c.Index*pgr.CELL_POINTER_SIZE_BYTE)+pgr.CELL_POINTER_SIZE_BYTE])
	kSize := binary.LittleEndian.Uint32((*nodeBuff)[off+1 : off+5])
	vSize := binary.LittleEndian.Uint32((*nodeBuff)[off+5 : off+9])

	item := RangeScanItem{}
	item.Key = make([]byte, kSize)
	item.Val = make([]byte, vSize)
	copy(item.Key, (*nodeBuff)[off+13:off+13+kSize])
	copy(item.Val, (*nodeBuff)[off+13+kSize:off+13+kSize+vSize])

	// check if current key has crossed upper bound(if upper bound is not nil), do not update cursor
	if c.UpperBound.Key != nil && bytes.Compare(c.UpperBound.Key, item.Key) == -1 {
		currNode.Unreference()
		return RangeScanItem{}, nil
	}

	if c.Index == itemCount-1 {
		// last item in this node, retrieve next node
		nextNodePid := binary.LittleEndian.Uint32((*nodeBuff)[43:47])
		if nextNodePid == 0 {
			fmt.Printf("No next node\n")
			item.HasNext = false
		} else {
			nextNode, _, err := c.tree.buffermanager.Get(nextNodePid)
			if err != nil {
				currNode.Unreference()
				return RangeScanItem{}, err
			}

			nextNode.Acquire(true)
			defer nextNode.Release(true)
			nextNodeBuff, _, err := currNode.RawBufferSlice()
			if err != nil {
				currNode.Unreference()
				nextNode.Unreference()
				return RangeScanItem{}, err
			}

			if itemC := binary.LittleEndian.Uint32((*nextNodeBuff)[17:21]); itemC == 0 {
				panic(fmt.Sprintf("Next Node: %d has no items", nextNodePid))
			}

			c.NodePid = nextNodePid
			c.Index = 0
			item.HasNext = true

			currNode.Unreference()
		}
	} else {
		// advance cursor to next index
		c.Index += 1
		item.HasNext = true
	}

	currNode.Unreference()
	return item, nil
}

// Prev iterates over the cursor and retrieves the next item and advance the cursor
// if no item is found.Key and value are set to nil
// when cursor reaches to start of iteration - no prev node - ri's HasPrev field is set to false
func (c *Cursor) Prev() (ri RangeScanItem, e error) {
	if c.NodePid == 0 {
		return RangeScanItem{}, BTreeError{Message: "Invalid cursor"}
	}

	currNode, _, err := c.tree.buffermanager.Get(c.NodePid)
	if err != nil {
		return RangeScanItem{}, err
	}

	currNode.Acquire(true)
	defer currNode.Release(true)

	nodeBuff, _, err := currNode.RawBufferSlice()
	if err != nil {
		return RangeScanItem{}, err
	}

	itemCount := binary.LittleEndian.Uint32((*nodeBuff)[17:21])
	if c.Index >= itemCount {
		return RangeScanItem{}, BTreeError{Message: fmt.Sprintf("Invalid index. Index %d is greater than node's item count of: %d", c.Index, itemCount)}
	}

	off := binary.LittleEndian.Uint32((*nodeBuff)[pgr.HEADER_SIZE_BYTES+(c.Index*pgr.CELL_POINTER_SIZE_BYTE)+1 : pgr.HEADER_SIZE_BYTES+(c.Index*pgr.CELL_POINTER_SIZE_BYTE)+pgr.CELL_POINTER_SIZE_BYTE])
	kSize := binary.LittleEndian.Uint32((*nodeBuff)[off+1 : off+5])
	vSize := binary.LittleEndian.Uint32((*nodeBuff)[off+5 : off+9])

	item := RangeScanItem{}
	item.Key = make([]byte, kSize)
	item.Val = make([]byte, vSize)
	copy(item.Key, (*nodeBuff)[off+13:off+13+kSize])
	copy(item.Val, (*nodeBuff)[off+13+kSize:off+13+kSize+vSize])

	// check if current key has crossed lower bound, do not update cursor
	if c.LowerBound.Key != nil && bytes.Compare(c.LowerBound.Key, item.Key) == 1 {
		return RangeScanItem{}, nil
	}

	if c.Index == 0 {
		// firt item in this node, retrieve prev node
		prevNodePid := binary.LittleEndian.Uint32((*nodeBuff)[47:51])
		if prevNodePid == 0 {
			fmt.Printf("No prev node\n")
			item.HasPrev = false
		} else {
			prevNode, _, err := c.tree.buffermanager.Get(prevNodePid)
			if err != nil {
				return RangeScanItem{}, err
			}

			prevNode.Acquire(true)
			defer prevNode.Release(true)
			prevNodeBuff, _, err := prevNode.RawBufferSlice()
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
			item.HasPrev = true

			currNode.Unreference()
		}
	} else {
		// retreat cursor to prev index
		c.Index -= 1
		item.HasPrev = true
	}

	currNode.Unreference()

	return item, nil
}

// Seek moves the cursor to the provided parameter `key`
// returns true/false depending on whether the key range was found
// and error if any.
func (c *Cursor) Seek(key []byte) (found bool, e error) {
	if key == nil {
		return false, BTreeError{Message: "A valid key is required."}
	}

	if c.LowerBound.Key != nil && bytes.Compare(key, c.LowerBound.Key) == -1 {
		return false, BTreeError{Message: "Invalid seek key. Key is less than lower bound"}
	}

	if c.UpperBound.Key != nil && bytes.Compare(key, c.UpperBound.Key) == 1 {
		return false, BTreeError{Message: "Invalid seek key. Key is greater than upper bound"}
	}

	rnge, err := c.tree.rangeGet(key)
	if err != nil {
		return false, err
	}

	newNodePid := binary.LittleEndian.Uint32(rnge[4:])
	idx := int32(binary.LittleEndian.Uint32(rnge[:4]))
	if idx < 0 {
		return false, BTreeError{Message: "key not found"}
	}

	if newNodePid != c.NodePid {
		// unreference old frame
		oldNode, _, err := c.tree.buffermanager.Get(c.NodePid)
		if err != nil {
			return false, BTreeError{Message: "Unable to unreference old node"}
		}

		oldNode.Unreference()
		oldNode.Unreference()
	} else {
		// landed on the same node. Current node referenced twice since we passed
		// through it again while searching for key. unreference.
		newNode, _, err := c.tree.buffermanager.Get(newNodePid)
		if err != nil {
			return false, BTreeError{Message: "Unable to unreference new node"}
		}

		newNode.Unreference()
		newNode.Unreference()
	}

	c.NodePid = newNodePid
	c.Index = uint32(idx)

	return true, nil
}

// SeekStart moves the cursor to the start of the range.
// When used with cursors with infinite lower bound, cursor seeks to start of
// the index, else seeks to lower bound.
// returns true if the key range was found else false
// and error if any.
func (c *Cursor) SeekStart() (found bool, e error) {
	var rnge []byte
	var err error

	if c.LowerBound.Key != nil {
		rnge, err = c.tree.rangeGet(c.LowerBound.Key)
		if err != nil {
			return false, err
		}
	} else {
		rnge, err = c.tree.rangeGetFirst()
		if err != nil {
			return false, err
		}
	}

	newNodePid := binary.LittleEndian.Uint32(rnge[4:])
	idx := int32(binary.LittleEndian.Uint32(rnge[:4]))
	if idx < 0 {
		return false, BTreeError{Message: "key not found"}
	}

	if newNodePid != c.NodePid {
		// unreference old frame
		oldNode, _, err := c.tree.buffermanager.Get(c.NodePid)
		if err != nil {
			return false, BTreeError{Message: "Unable to unreference old node"}
		}

		oldNode.Unreference()
		oldNode.Unreference()
	} else {
		// landed on the same node. Current node referenced twice since we passed
		// through it again while searching for key. unreference.
		newNode, _, err := c.tree.buffermanager.Get(newNodePid)
		if err != nil {
			return false, BTreeError{Message: "Unable to unreference new node"}
		}

		newNode.Unreference()
		newNode.Unreference()
	}

	c.NodePid = newNodePid
	c.Index = uint32(idx)

	return true, nil
}

// SeekEnd moves the cursor to the end of the range.
// When used with cursors with infinite upper bound, cursor seeks to end of
// the index, else seeks to upper bound.
// returns true/false depending on whether the key range was found
// and error if any.
func (c *Cursor) SeekEnd() (found bool, e error) {
	var rnge []byte
	var err error

	if c.UpperBound.Key != nil {
		rnge, err = c.tree.rangeGet(c.UpperBound.Key)
		if err != nil {
			return false, err
		}
	} else {
		rnge, err = c.tree.rangeGetLast()
		if err != nil {
			return false, err
		}
	}

	newNodePid := binary.LittleEndian.Uint32(rnge[4:])
	idx := int32(binary.LittleEndian.Uint32(rnge[:4]))
	if idx < 0 {
		return false, BTreeError{Message: "key not found"}
	}

	if newNodePid != c.NodePid {
		// unreference old frame
		oldNode, _, err := c.tree.buffermanager.Get(c.NodePid)
		if err != nil {
			return false, BTreeError{Message: "Unable to unreference old node"}
		}

		oldNode.Unreference()
		oldNode.Unreference()
	} else {
		// landed on the same node. Current node referenced twice since we passed
		// through it again while searching for key. unreference.
		newNode, _, err := c.tree.buffermanager.Get(newNodePid)
		if err != nil {
			return false, BTreeError{Message: "Unable to unreference new node"}
		}

		newNode.Unreference()
		newNode.Unreference()
	}

	c.NodePid = newNodePid
	c.Index = uint32(idx)

	return true, nil
}

// Close terminates a cursor by unreferencing current page the cursor is at
func (c *Cursor) Close() {
	currNode, _, err := c.tree.buffermanager.Get(c.NodePid)
	if err != nil {
		panic(fmt.Sprintf("Node %d held by cursor does not exists.", c.NodePid))
	}

	// every Get() references a frame, s unreference the frame twice.
	currNode.Unreference()
	currNode.Unreference()
	// invalidate the cursor
	c.NodePid = 0
	c.tree = nil
	c.UpperBound.Key = nil
	c.LowerBound.Key = nil
}
