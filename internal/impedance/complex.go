package impedance

import "math"

// Complex — комплексное число (re + i·im).
type Complex struct {
	Re float64 `json:"re"`
	Im float64 `json:"im"`
}

// Cx создаёт комплексное число.
func Cx(re, im float64) Complex { return Complex{Re: re, Im: im} }

func (a Complex) Add(b Complex) Complex { return Complex{a.Re + b.Re, a.Im + b.Im} }
func (a Complex) Sub(b Complex) Complex { return Complex{a.Re - b.Re, a.Im - b.Im} }
func (a Complex) Mul(b Complex) Complex {
	return Complex{a.Re*b.Re - a.Im*b.Im, a.Re*b.Im + a.Im*b.Re}
}
func (a Complex) Div(b Complex) Complex {
	d := b.Re*b.Re + b.Im*b.Im
	if d == 0 {
		return Complex{math.NaN(), math.NaN()}
	}
	return Complex{(a.Re*b.Re + a.Im*b.Im) / d, (a.Im*b.Re - a.Re*b.Im) / d}
}
func (a Complex) Abs2() float64 { return a.Re*a.Re + a.Im*a.Im }
func (a Complex) Abs() float64  { return math.Hypot(a.Re, a.Im) }
func (a Complex) Conj() Complex { return Complex{a.Re, -a.Im} }
func (a Complex) Neg() Complex  { return Complex{-a.Re, -a.Im} }
