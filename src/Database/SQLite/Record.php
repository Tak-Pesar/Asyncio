<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Database\SQLite;

abstract class Record {
	public static function varint(int $value) : string {
		if($value >= 0 and $value < 0x80){
			return chr($value);
		} else if(($value >> 56) & 0xff){
			$last = chr($value & 0xff);
			$value = ($value >> 8) & 0x00ffffffffffffff;
			$bytes = strval(null);
			for($i = 0;$i < 8;$i++){
				$bytes = chr(($value & 0x7f) | 0x80).$bytes;
				$value >>= 7;
			}
			return $bytes.$last;
		} else {
			$bytes = chr($value & 0x7f);
			$value >>= 7;
			while($value > 0){
				$bytes = chr(($value & 0x7f) | 0x80).$bytes;
				$value >>= 7;
			}
			return $bytes;
		}
	}
	public static function read(string $data,int & $offset) : int {
		$value = 0;
		for($i = 0;$i < 8;$i++){
			$byte = ord($data[$offset++]);
			$value = ($value << 7) | ($byte & 0x7f);
			if($byte < 0x80){
				return $value;
			}
		}
		return ($value << 8) | ord($data[$offset++]);
	}
	public static function encode(array $values,bool $compact = true) : string {
		$types = strval(null);
		$body = strval(null);
		foreach($values as $value){
			if(is_null($value)){
				$types .= chr(0);
			} else if(is_int($value) or is_bool($value)){
				$value = intval($value);
				if($compact and ($value === 0 or $value === 1)){
					$types .= chr(8 + $value);
				} else if($value >= -0x80 and $value <= 0x7f){
					$types .= chr(1);
					$body .= chr($value & 0xff);
				} else if($value >= -0x8000 and $value <= 0x7fff){
					$types .= chr(2);
					$body .= pack('n',$value & 0xffff);
				} else if($value >= -0x800000 and $value <= 0x7fffff){
					$types .= chr(3);
					$body .= substr(pack('N',$value & 0xffffff),1);
				} else if($value >= -0x80000000 and $value <= 0x7fffffff){
					$types .= chr(4);
					$body .= pack('N',$value & 0xffffffff);
				} else if($value >= -0x800000000000 and $value <= 0x7fffffffffff){
					$types .= chr(5);
					$body .= substr(pack('J',$value),2);
				} else {
					$types .= chr(6);
					$body .= pack('J',$value);
				}
			} else if(is_float($value)){
				if(is_nan($value)){
					$types .= chr(0);
				} else {
					$types .= chr(7);
					$body .= pack('E',$value);
				}
			} else if($value instanceof Blob){
				$types .= self::varint(12 + strlen($value->data) * 2);
				$body .= $value->data;
			} else {
				$value = strval($value);
				$types .= self::varint(13 + strlen($value) * 2);
				$body .= $value;
			}
		}
		$length = strlen($types) + 1;
		if($length > 0x7f){
			$length = strlen($types) + 2 > 0x3fff ? strlen($types) + 3 : strlen($types) + 2;
		}
		return self::varint($length).$types.$body;
	}
	public static function decode(string $data) : array {
		$offset = 0;
		$size = strlen($data);
		$end = self::read($data,$offset);
		if($end > $size){
			throw new \UnexpectedValueException('The record header is malformed');
		}
		$position = $end;
		$values = array();
		while($offset < $end){
			$type = ord($data[$offset]);
			if($type < 0x80){
				$offset++;
			} else {
				$type = self::read($data,$offset);
			}
			switch($type){
				case 0:
					$values []= null;
					break;
				case 1:
					$value = ord($data[$position]);
					$values []= $value < 0x80 ? $value : $value - 0x100;
					$position += 1;
					break;
				case 2:
					$value = unpack('n',$data,$position)[1];
					$values []= $value < 0x8000 ? $value : $value - 0x10000;
					$position += 2;
					break;
				case 3:
					$value = unpack('N',chr(0).substr($data,$position,3))[1];
					$values []= $value < 0x800000 ? $value : $value - 0x1000000;
					$position += 3;
					break;
				case 4:
					$value = unpack('N',$data,$position)[1];
					$values []= $value < 0x80000000 ? $value : $value - 0x100000000;
					$position += 4;
					break;
				case 5:
					$values []= unpack('J',str_repeat($data[$position] < chr(0x80) ? chr(0) : chr(0xff),2).substr($data,$position,6))[1];
					$position += 6;
					break;
				case 6:
					$values []= unpack('J',$data,$position)[1];
					$position += 8;
					break;
				case 7:
					$values []= unpack('E',$data,$position)[1];
					$position += 8;
					break;
				case 8:
					$values []= 0;
					break;
				case 9:
					$values []= 1;
					break;
				case 10:
				case 11:
					throw new \UnexpectedValueException('The record uses a reserved serial type');
				default:
					$length = ($type - 12) >> 1;
					if($position + $length > $size){
						throw new \UnexpectedValueException('The record body is truncated');
					}
					$value = substr($data,$position,$length);
					$values []= $type & 1 ? $value : new Blob($value);
					$position += $length;
			}
		}
		if($position > $size){
			throw new \UnexpectedValueException('The record body is truncated');
		}
		return $values;
	}
	public static function compare(mixed $a,mixed $b) : int {
		if(is_int($a)){
			if(is_int($b)){
				return $a <=> $b;
			} else if(is_float($b)){
				return self::mixed($a,$b);
			} else {
				return is_null($b) ? 1 : -1;
			}
		} else if(is_string($a)){
			if(is_string($b)){
				return strcmp($a,$b) <=> 0;
			} else {
				return $b instanceof Blob ? -1 : 1;
			}
		} else if(is_null($a)){
			return is_null($b) ? 0 : -1;
		} else if(is_float($a)){
			if(is_float($b)){
				return $a <=> $b;
			} else if(is_int($b)){
				return - self::mixed($b,$a);
			} else {
				return is_null($b) ? 1 : -1;
			}
		} else {
			return $b instanceof Blob ? strcmp($a->data,$b->data) <=> 0 : 1;
		}
	}
	private static function mixed(int $integer,float $real) : int {
		if($real >= 9223372036854775808.0){
			return -1;
		} else if($real < -9223372036854775808.0){
			return 1;
		}
		$truncated = intval($real);
		if($integer !== $truncated){
			return $integer <=> $truncated;
		}
		return floatval($integer) <=> $real;
	}
	public static function order(array $a,array $b) : int {
		$count = min(count($a),count($b));
		for($i = 0;$i < $count;$i++){
			$left = $a[$i];
			$right = $b[$i];
			if(is_int($left) and is_int($right)){
				if($left !== $right){
					return $left < $right ? -1 : 1;
				}
			} else if($result = self::compare($left,$right)){
				return $result;
			}
		}
		return 0;
	}
	public static function affinity(string $type) : string {
		$type = strtoupper($type);
		return match(true){
			str_contains($type,'INT') => 'INTEGER',
			str_contains($type,'CHAR') , str_contains($type,'CLOB') , str_contains($type,'TEXT') => 'TEXT',
			str_contains($type,'BLOB') , trim($type) === strval(null) => 'BLOB',
			str_contains($type,'REAL') , str_contains($type,'FLOA') , str_contains($type,'DOUB') => 'REAL',
			default => 'NUMERIC'
		};
	}
	public static function apply(mixed $value,string $affinity) : mixed {
		if(is_bool($value)){
			$value = intval($value);
		}
		switch($affinity){
			case 'TEXT':
				return is_int($value) ? strval($value) : (is_float($value) ? self::text($value) : $value);
			case 'INTEGER':
			case 'NUMERIC':
				if(is_string($value)){
					$number = self::numeric($value);
					$value = is_null($number) ? $value : $number;
				}
				return is_float($value) ? self::integral($value) : $value;
			case 'REAL':
				if(is_string($value)){
					$number = self::numeric($value);
					$value = is_null($number) ? $value : $number;
				}
				return is_int($value) ? floatval($value) : $value;
			default:
				return $value;
		}
	}
	public static function integral(float $value) : int | float {
		if(is_finite($value) and $value > -9223372036854775808.0 and $value < 9223372036854775808.0 and floor($value) === $value){
			$integer = intval($value);
			return floatval($integer) === $value ? $integer : $value;
		}
		return $value;
	}
	public static function numeric(string $text) : int | float | null {
		if(preg_match('/^\s*([+-]?)(\d+)?(\.\d*)?([eE][+-]?\d+)?\s*$/',$text,$match) and (($match[2] ?? strval(null)) !== strval(null) or strlen($match[3] ?? strval(null)) > 1)){
			if(($match[3] ?? strval(null)) === strval(null) and ($match[4] ?? strval(null)) === strval(null)){
				$digits = ltrim($match[2],'0');
				if(strlen($digits) < 19 or (strlen($digits) === 19 and strcmp($digits,$match[1] === chr(45) ? '9223372036854775808' : '9223372036854775807') <= 0)){
					return ($match[1] === chr(45) and $digits === '9223372036854775808') ? PHP_INT_MIN : intval($match[1].($digits === strval(null) ? '0' : $digits));
				}
			}
			return floatval(trim($text));
		}
		return null;
	}
	public static function prefix(string $text) : int | float {
		if(preg_match('/^\s*[+-]?(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?/',$text,$match)){
			$number = self::numeric($match[0]);
			return is_null($number) ? 0 : $number;
		}
		return 0;
	}
	public static function text(float $value) : string {
		if(is_nan($value)){
			return 'NaN';
		} else if(is_infinite($value)){
			return $value > 0 ? 'Inf' : '-Inf';
		} else if($value == 0){
			return '0.0';
		}
		list($mantissa,$exponent) = explode(chr(101),sprintf('%.14e',$value));
		$exponent = intval($exponent);
		$sign = $mantissa[0] === chr(45) ? chr(45) : strval(null);
		$digits = rtrim(str_replace(array(chr(45),chr(46)),strval(null),$mantissa),'0');
		$digits = $digits === strval(null) ? '0' : $digits;
		if($exponent < -4 or $exponent > 14){
			return $sign.$digits[0].chr(46).(strlen($digits) > 1 ? substr($digits,1) : '0').chr(101).($exponent < 0 ? chr(45) : chr(43)).str_pad(strval(abs($exponent)),2,'0',STR_PAD_LEFT);
		} else if($exponent < 0){
			return $sign.'0.'.str_repeat('0',- $exponent - 1).$digits;
		} else {
			$digits = str_pad($digits,$exponent + 1,'0');
			$fraction = substr($digits,$exponent + 1);
			return $sign.substr($digits,0,$exponent + 1).chr(46).($fraction === strval(null) ? '0' : $fraction);
		}
	}
}

?>