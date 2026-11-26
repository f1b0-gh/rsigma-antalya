"""Narrow experimental algebra. No arbitrary SQL rewriting or inferred source type."""
from dataclasses import dataclass
import math
from harness import UnsupportedProfile


@dataclass(frozen=True)
class Profile:
    field: str
    sql_type: str

    @property
    def ident(self):
        return '`'+self.field.replace('\\','\\\\').replace('`','\\`')+'`'

    @property
    def nullable(self):
        return self.sql_type.startswith('Nullable(')

    def bounds(self):
        ty = self.sql_type[9:-1] if self.nullable else self.sql_type
        for signed in (True, False):
            for bits in (8,16,32,64):
                if ty == ('Int' if signed else 'UInt')+str(bits):
                    return (-(2**(bits-1)),2**(bits-1)-1) if signed else (0,2**bits-1)
        raise UnsupportedProfile('Requires a validated scalar integer column: '+self.sql_type)

    def true(self):
        return 'isNotNull('+self.ident+')' if self.nullable else '1'

    def predicate(self, expression):
        return 'ifNull('+expression+', 0)' if self.nullable else expression


def literal_domain(value):
    if type(value) is not int or not -(2**63) <= value <= 2**64-1:
        raise UnsupportedProfile('Requires a Sigma-representable signed/unsigned 64-bit integer literal')


def integer_comparison(profile, op, value):
    low, high = profile.bounds()
    literal_domain(value)
    if op not in ('=','>','>=','<','<=') or type(value) is not int:
        raise UnsupportedProfile('Requires an integer literal and supported operator')
    if op == '=':
        return '0' if not low <= value <= high else profile.predicate(f'({profile.ident} = {value})')
    if op == '>':
        value += 1
        op = '>='
    elif op == '<':
        value -= 1
        op = '<='
    if op == '>=':
        if value <= low:
            return profile.true()
        if value > high:
            return '0'
    else:
        if value >= high:
            return profile.true()
        if value < low:
            return '0'
    return profile.predicate(f'({profile.ident} {op} {value})')


def exact_integer_literals(profile, values):
    low, high = profile.bounds()
    result = []
    for value in values:
        if type(value) is float:
            # Larger integer sources may round together in Rust's float lane.
            # Do not erase float intent in that domain.
            if not math.isfinite(value) or abs(value) >= 2**52 or not value.is_integer():
                raise UnsupportedProfile('Float equality is outside the proven small integral domain')
            value = int(value)
        if type(value) is not int:
            raise UnsupportedProfile('Unsupported literal kind')
        literal_domain(value)
        result.append(value)
    return result, low, high


def any_equal(profile, values):
    values, low, high = exact_integer_literals(profile, values)
    values = sorted({x for x in values if low <= x <= high})
    if not values:
        return '0'
    if len(values) == 1:
        return integer_comparison(profile, '=', values[0])
    return profile.predicate('('+profile.ident+' IN ('+', '.join(map(str, values))+'))')


def all_equal(profile, values):
    values, low, high = exact_integer_literals(profile, values)
    if not values:
        raise UnsupportedProfile('Empty Sigma all-list requires the general path')
    if len(set(values)) > 1 or not low <= values[0] <= high:
        return '0'
    return integer_comparison(profile, '=', values[0])


def interval(profile, conditions):
    low, high = profile.bounds()
    original = low, high
    for op, value in conditions:
        literal_domain(value)
        if type(value) is not int or op not in ('>=','>','<=','<','='):
            raise UnsupportedProfile('Interval proof requires integer bounds')
        if op in ('>=','>','='):
            low = max(low, value + (op == '>'))
        if op in ('<=','<','='):
            high = min(high, value - (op == '<'))
    if low > high:
        return '0'
    if low == high:
        return integer_comparison(profile, '=', low)
    parts = []
    if low > original[0]:
        parts.append(integer_comparison(profile,'>=',low))
    if high < original[1]:
        parts.append(integer_comparison(profile,'<=',high))
    return ' AND '.join(parts) if parts else profile.true()


def negate(predicate):
    return 'NOT ('+predicate+')'
