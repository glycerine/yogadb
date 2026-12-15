package ramflextree

import (
	"bytes"
	"fmt"
	"time"
)

func FirstDiff(dbA, dbB *FlexDB) string {

	if dbA == nil {
		panic("cannot diff nil database A")
	}
	if dbB == nil {
		panic("cannot diff nil database B")
	}

	if dbA == dbB {
		return ""
	}
	if dbA.Path == dbB.Path {
		return ""
	}

	nA := dbA.lenExact(nil)
	nB := dbB.lenExact(nil)
	smaller := min(nA, nB)

	if nA == 0 && nB == 0 {
		return "identical databases, but no keys in either."
	}
	if nA == 0 {
		return fmt.Sprintf("A has zero keys. B has %v keys.", nB)
	}
	if nB == 0 {
		return fmt.Sprintf("A has %v keys. B has zero keys.", nA)
	}

	roA, err := dbA.beginView(nil)
	if err != nil {
		return fmt.Sprintf("A: %v", err)
	}
	defer roA.Close()
	roB, err := dbB.beginView(nil)
	if err != nil {
		return fmt.Sprintf("B: %v", err)
	}
	defer roB.Close()

	itA := roA.NewIter()
	defer itA.Close()
	itA.SeekFirst()

	itB := roB.NewIter()
	defer itB.Close()
	itB.SeekFirst()

	var i int64
	for ; i < smaller; i++ {

		va := itA.Valid()
		vb := itB.Valid()

		switch {
		case !va && !vb:
			return fmt.Sprintf("no diff seen after %v keys of (nA: %v, nB: %v)", i, nA, nB)

		case va && !vb:
			return fmt.Sprintf("no more data in B('%v') at i = %v", dbB.Path, i)

		case !va && vb:
			return fmt.Sprintf("no more data in A('%v') at i = %v", dbA.Path, i)

		case va && vb:
			// both valid, compare them
			ka, va, vtypa, _, foundA, errA := itA.GetAnySize()
			panicOn(errA)
			if !foundA {
				panicf("i=%v how can itA be valid but return not found?", i)
			}
			kb, vb, vtypb, _, foundB, errB := itB.GetAnySize()
			panicOn(errB)
			if !foundB {
				panicf("i=%v how can itB be valid but return not found?", i)
			}
			if vtypa != vtypb {
				return fmt.Sprintf("vtyp diff at i=%v, vtypA='%v' but vtypB='%v'", i, vtypa, vtypb)
			}
			if ka != kb {
				return fmt.Sprintf("key diff at i=%v, keyA='%v' but keyB='%v'", i, ka, kb)
			}
			cmp := bytes.Compare(va, vb)
			if cmp != 0 {
				return fmt.Sprintf("value diff at i=%v, keyA==keyB:'%v' but va=\n%v\n vb=\n%v\n", i, ka, string(va), string(vb))
			}
			hlcA := itA.Hlc()
			hlcB := itB.Hlc()
			if hlcA != hlcB {
				return fmt.Sprintf("hlc diff at i=%v, keys agree:'%v' and values agree, but hlcA='%v' (%v); while hlcB='%v' (%v)", i, ka, hlcA, nice(time.Unix(0, int64(hlcA))), hlcB, nice(time.Unix(0, int64(hlcB))))
			}
		}
		itA.Next()
		itB.Next()
	}
	return fmt.Sprintf("no diff seen after %v keys of (nA: %v, nB: %v)", i, nA, nB)
}
