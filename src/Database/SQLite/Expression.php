<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Database\SQLite;

use Tak\Asyncio\Database\Errors\QueryError;

use Tak\Asyncio\Database\Errors\UnsupportedError;

abstract class Expression {
	public const array NUMERIC = array('INTEGER','REAL','NUMERIC');
	public const array AGGREGATES = array('count','sum','total','avg','min','max','group_concat','string_agg');
	public const array MISSING = array('julianday','timediff','printf','format','glob','like','likelihood','likely','unlikely','soundex','sqlite_version','sqlite_source_id','sqlite_compileoption_get','sqlite_compileoption_used','sqlite_offset','load_extension','json','json_array','json_array_length','json_extract','json_insert','json_object','json_patch','json_remove','json_replace','json_set','json_type','json_valid','json_quote','json_group_array','json_group_object','unhex','concat','concat_ws','acos','asin','atan','atan2','ceil','ceiling','cos','degrees','exp','floor','ln','log','log10','log2','mod','pi','pow','power','radians','sin','sqrt','tan','trunc','subtype','median','percentile');

	private static array $patterns = array();

	public static function bind(mixed $value) : mixed {
		return match(true){
			is_null($value) , is_int($value) , is_float($value) , is_string($value) , $value instanceof Blob => $value,
			is_bool($value) => intval($value),
			$value instanceof \DateTimeInterface => $value->format('Y-m-d H:i:s'),
			$value instanceof \BackedEnum => $value->value,
			$value instanceof \Stringable => strval($value),
			default => throw new \InvalidArgumentException('A value of type '.get_debug_type($value).' can not be bound to a statement !')
		};
	}
	public static function output(mixed $value) : mixed {
		return $value instanceof Blob ? $value->data : $value;
	}
	public static function truth(mixed $value) : ? bool {
		if(is_null($value)){
			return null;
		} else if(is_int($value) or is_float($value)){
			return $value != 0;
		} else {
			return Record::prefix(strval($value)) != 0;
		}
	}
	public static function number(mixed $value) : int | float | null {
		if(is_null($value) or is_int($value) or is_float($value)){
			return $value;
		}
		return Record::prefix(strval($value));
	}
	public static function string(mixed $value) : ? string {
		if(is_null($value) or is_string($value)){
			return $value;
		} else if(is_float($value)){
			return Record::text($value);
		}
		return strval($value);
	}
	public static function integer(mixed $value) : ? int {
		$value = self::number($value);
		if(is_float($value)){
			if(is_nan($value)){
				return 0;
			}
			return $value >= 9223372036854775807.0 ? PHP_INT_MAX : ($value <= -9223372036854775808.0 ? PHP_INT_MIN : intval($value));
		}
		return $value;
	}
	public static function key(mixed $value) : string {
		return match(true){
			is_null($value) => 'n',
			is_int($value) => 'i'.$value,
			is_float($value) => is_int(Record::integral($value)) ? 'i'.intval($value) : 'f'.var_export($value,true),
			is_string($value) => 's'.$value,
			default => 'b'.strval($value)
		};
	}
	public static function type(mixed $value) : string {
		return match(true){
			is_null($value) => 'null',
			is_int($value) => 'integer',
			is_float($value) => 'real',
			is_string($value) => 'text',
			default => 'blob'
		};
	}
	public static function coerce(mixed $left,string $first,mixed $right,string $second) : array {
		if(in_array($first,self::NUMERIC,true)){
			if(in_array($second,self::NUMERIC,true) === false){
				$right = Record::apply($right,'NUMERIC');
			}
		} else if(in_array($second,self::NUMERIC,true)){
			$left = Record::apply($left,'NUMERIC');
		} else if($first === 'TEXT' and $second === strval(null)){
			$right = Record::apply($right,'TEXT');
		} else if($second === 'TEXT' and $first === strval(null)){
			$left = Record::apply($left,'TEXT');
		}
		return array($left,$right);
	}
	public static function arithmetic(string $operator,mixed $left,mixed $right) : mixed {
		if(is_null($left) or is_null($right)){
			return null;
		}
		if($operator === '||'){
			return self::string($left).self::string($right);
		}
		if(in_array($operator,array(chr(38),chr(124),'<<','>>'),true)){
			$a = self::integer($left);
			$b = self::integer($right);
			if($operator === chr(38)){
				return $a & $b;
			} else if($operator === chr(124)){
				return $a | $b;
			}
			if($b < 0){
				$operator = $operator === '<<' ? '>>' : '<<';
				$b = $b <= -64 ? 64 : - $b;
			}
			if($operator === '<<'){
				return $b >= 64 ? 0 : $a << $b;
			}
			return $b >= 64 ? ($a < 0 ? -1 : 0) : $a >> $b;
		}
		$a = self::number($left);
		$b = self::number($right);
		switch($operator){
			case chr(43):
				return $a + $b;
			case chr(45):
				return $a - $b;
			case chr(42):
				return $a * $b;
			case chr(47):
				if($b == 0){
					return null;
				} else if(is_int($a) and is_int($b)){
					return ($a === PHP_INT_MIN and $b === -1) ? - floatval($a) : intdiv($a,$b);
				}
				return $a / $b;
			default:
				$x = self::integer($a);
				$y = self::integer($b);
				if($y === 0){
					return null;
				}
				$result = $y === -1 ? 0 : $x % $y;
				return (is_float($a) or is_float($b)) ? floatval($result) : $result;
		}
	}
	public static function cast(mixed $value,string $type) : mixed {
		if(is_null($value)){
			return null;
		}
		switch(Record::affinity($type)){
			case 'TEXT':
				return self::string($value);
			case 'BLOB':
				return $value instanceof Blob ? $value : new Blob(strval(self::string($value)));
			case 'INTEGER':
				if(is_string($value) or $value instanceof Blob){
					return preg_match('/^\s*[+-]?\d+/',strval($value),$match) ? self::integer(Record::numeric($match[0]) ?? floatval($match[0])) : 0;
				}
				return self::integer($value);
			case 'REAL':
				return floatval(self::number($value));
			default:
				if(is_int($value) or is_float($value)){
					return $value;
				}
				$number = self::number($value);
				return is_float($number) ? Record::integral($number) : $number;
		}
	}
	public static function like(string $kind,string $pattern,string $subject,? string $escape = null) : bool {
		$id = $kind.chr(0).$escape.chr(0).$pattern;
		if(array_key_exists($id,self::$patterns) === false){
			if(count(self::$patterns) > 256){
				self::$patterns = array();
			}
			$character = '(?:[\x00-\x7f]|[\xc0-\xff][\x80-\xbf]*)';
			$regex = strval(null);
			$length = strlen($pattern);
			for($i = 0;$i < $length;$i++){
				$byte = $pattern[$i];
				if($kind === 'LIKE'){
					if(is_null($escape) === false and $escape !== strval(null) and $byte === $escape[0] and $i + 1 < $length){
						$regex .= preg_quote($pattern[++$i],chr(126));
					} else if($byte === chr(37)){
						$regex .= '.*';
					} else if($byte === chr(95)){
						$regex .= $character;
					} else {
						$regex .= preg_quote($byte,chr(126));
					}
				} else if($byte === chr(42)){
					$regex .= '.*';
				} else if($byte === chr(63)){
					$regex .= $character;
				} else if($byte === chr(91) and ($close = strpos($pattern,chr(93),$i + 2)) !== false){
					$set = substr($pattern,$i + 1,$close - $i - 1);
					$negate = $set[0] === chr(94);
					$set = $negate ? substr($set,1) : $set;
					$regex .= chr(91).($negate ? chr(94) : strval(null)).preg_replace('/([\\\\\\]\\[^~])/','\\\\$1',$set).chr(93);
					$i = $close;
				} else {
					$regex .= preg_quote($byte,chr(126));
				}
			}
			self::$patterns[$id] = chr(126).chr(94).$regex.chr(36).chr(126).($kind === 'LIKE' ? 'isD' : 'sD');
		}
		return preg_match(self::$patterns[$id],$subject) === 1;
	}
	private static function moment(array $arguments) : int {
		$value = $arguments[0] ?? 'now';
		$modifiers = array_map(static fn(mixed $modifier) : string => strtolower(strval($modifier)),array_slice($arguments,1));
		if(array_diff($modifiers,array('unixepoch','utc'))){
			throw new UnsupportedError('Date modifiers other than unixepoch and utc are not supported by the native SQLite driver');
		}
		if(is_string($value) and strtolower($value) === 'now'){
			return time();
		} else if(is_int($value) or is_float($value)){
			if(in_array('unixepoch',$modifiers,true) === false){
				throw new UnsupportedError('Julian day numbers are not supported by the native SQLite driver');
			}
			return intval($value);
		}
		$time = date_create_immutable(strval($value),new \DateTimeZone('UTC'));
		return $time === false ? throw new UnsupportedError('The date '.strval($value).' is not understood by the native SQLite driver') : $time->getTimestamp();
	}
	public static function call(string $name,array $arguments) : mixed {
		$count = count($arguments);
		$first = $arguments[0] ?? null;
		$arity = static function(int $minimum,int $maximum = -1) use($name,$count) : void {
			if($count < $minimum or $count > ($maximum < 0 ? $minimum : $maximum)){
				throw new QueryError('wrong number of arguments to function '.$name.'()',1);
			}
		};
		switch($name){
			case 'abs':
				$arity(1);
				$number = self::number($first);
				return $number === PHP_INT_MIN ? throw new QueryError('integer overflow',1) : (is_null($number) ? null : abs(is_string($first) ? floatval($number) : $number));
			case 'coalesce':
			case 'ifnull':
				$arity(2,PHP_INT_MAX);
				foreach($arguments as $argument){
					if(is_null($argument) === false){
						return $argument;
					}
				}
				return null;
			case 'iif':
			case 'if':
				$arity(3);
				return self::truth($first) ? $arguments[1] : $arguments[2];
			case 'nullif':
				$arity(2);
				return (is_null($first) === false and is_null($arguments[1]) === false and Record::compare($first,$arguments[1]) === 0) ? null : $first;
			case 'typeof':
				$arity(1);
				return self::type($first);
			case 'length':
			case 'octet_length':
				$arity(1);
				if(is_null($first)){
					return null;
				}
				return (is_string($first) and $name === 'length') ? mb_strlen($first,'UTF-8') : strlen(strval(self::string($first)));
			case 'lower':
				$arity(1);
				return is_null($first) ? null : strtolower(strval(self::string($first)));
			case 'upper':
				$arity(1);
				return is_null($first) ? null : strtoupper(strval(self::string($first)));
			case 'hex':
				$arity(1);
				return strtoupper(bin2hex(strval(self::string($first))));
			case 'quote':
				$arity(1);
				return match(true){
					is_null($first) => 'NULL',
					is_int($first) , is_float($first) => self::string($first),
					is_string($first) => chr(39).str_replace(chr(39),chr(39).chr(39),$first).chr(39),
					default => 'X'.chr(39).strtoupper(bin2hex(strval($first))).chr(39)
				};
			case 'substr':
			case 'substring':
				$arity(2,3);
				if(is_null($first) or is_null($arguments[1]) or ($count === 3 and is_null($arguments[2]))){
					return null;
				}
				$binary = $first instanceof Blob;
				$subject = strval(self::string($first));
				$length = $binary ? strlen($subject) : mb_strlen($subject,'UTF-8');
				$start = intval(self::integer($arguments[1]));
				$size = $count === 3 ? intval(self::integer($arguments[2])) : PHP_INT_MAX >> 1;
				$backwards = $size < 0;
				$size = abs($size);
				if($start < 0){
					$start += $length;
					if($start < 0){
						$size = max(0,$size + $start);
						$start = 0;
					}
				} else if($start > 0){
					$start--;
				} else if($size > 0){
					$size--;
				}
				if($backwards){
					$start -= $size;
					if($start < 0){
						$size += $start;
						$start = 0;
					}
				}
				$size = max(0,$size);
				return $binary ? new Blob(substr($subject,$start,$size)) : mb_substr($subject,$start,$size,'UTF-8');
			case 'trim':
			case 'ltrim':
			case 'rtrim':
				$arity(1,2);
				if(is_null($first) or ($count === 2 and is_null($arguments[1]))){
					return null;
				}
				$subject = strval(self::string($first));
				$characters = $count === 2 ? preg_split('//u',strval(self::string($arguments[1])),-1,PREG_SPLIT_NO_EMPTY) : array(chr(32));
				if(empty($characters)){
					return $subject;
				}
				$set = '(?:'.implode(chr(124),array_map(static fn(string $character) : string => preg_quote($character,chr(126)),$characters)).')+';
				if($name !== 'rtrim'){
					$subject = strval(preg_replace(chr(126).chr(94).$set.chr(126),strval(null),$subject));
				}
				if($name !== 'ltrim'){
					$subject = strval(preg_replace(chr(126).$set.'$~D',strval(null),$subject));
				}
				return $subject;
			case 'replace':
				$arity(3);
				if(in_array(null,$arguments,true)){
					return null;
				}
				$search = strval(self::string($arguments[1]));
				return $search === strval(null) ? self::string($first) : str_replace($search,strval(self::string($arguments[2])),strval(self::string($first)));
			case 'instr':
				$arity(2);
				if(is_null($first) or is_null($arguments[1])){
					return null;
				}
				if($first instanceof Blob and $arguments[1] instanceof Blob){
					$position = strpos($first->data,$arguments[1]->data);
				} else {
					$position = mb_strpos(strval(self::string($first)),strval(self::string($arguments[1])),0,'UTF-8');
				}
				return $position === false ? 0 : $position + 1;
			case 'round':
				$arity(1,2);
				if(is_null($first) or ($count === 2 and is_null($arguments[1]))){
					return null;
				}
				return round(floatval(self::number($first)),$count === 2 ? max(0,min(30,intval(self::integer($arguments[1])))) : 0);
			case 'min':
			case 'max':
				$arity(1,PHP_INT_MAX);
				$best = $first;
				foreach($arguments as $argument){
					if(is_null($argument)){
						return null;
					}
					$order = Record::compare($argument,$best);
					if($name === 'min' ? $order < 0 : $order > 0){
						$best = $argument;
					}
				}
				return $best;
			case 'random':
				$arity(0);
				return random_int(PHP_INT_MIN,PHP_INT_MAX);
			case 'randomblob':
				$arity(1);
				return new Blob(random_bytes(max(1,intval(self::integer($first)))));
			case 'zeroblob':
				$arity(1);
				return new Blob(str_repeat(chr(0),max(0,intval(self::integer($first)))));
			case 'char':
				return implode(array_map(static fn(mixed $code) : string => strval(mb_chr(intval(self::integer($code)),'UTF-8')),$arguments));
			case 'unicode':
				$arity(1);
				$text = strval(self::string($first));
				return $text === strval(null) ? null : mb_ord($text,'UTF-8');
			case 'sign':
				$arity(1);
				$number = (is_int($first) or is_float($first)) ? $first : (is_string($first) ? Record::numeric($first) : null);
				return is_null($number) ? null : $number <=> 0;
			case 'unixepoch':
				return self::moment($arguments);
			case 'current_timestamp':
			case 'datetime':
				return gmdate('Y-m-d H:i:s',self::moment($arguments));
			case 'current_date':
			case 'date':
				return gmdate('Y-m-d',self::moment($arguments));
			case 'current_time':
			case 'time':
				return gmdate('H:i:s',self::moment($arguments));
			case 'strftime':
				$arity(1,PHP_INT_MAX);
				$moment = self::moment(array_slice($arguments,1));
				return preg_replace_callback('/%(.)/',static fn(array $match) : string => match($match[1]){
					'Y' => gmdate('Y',$moment),
					'm' => gmdate('m',$moment),
					'd' => gmdate('d',$moment),
					'H' => gmdate('H',$moment),
					'M' => gmdate('i',$moment),
					'S' => gmdate('s',$moment),
					's' => strval($moment),
					'j' => str_pad(strval(intval(gmdate('z',$moment)) + 1),3,'0',STR_PAD_LEFT),
					'w' => gmdate('w',$moment),
					'%' => '%',
					default => throw new UnsupportedError('The strftime format %'.$match[1].' is not supported by the native SQLite driver')
				},strval(self::string($first)));
			default:
				if(in_array($name,self::MISSING,true)){
					throw new UnsupportedError('The function '.$name.'() is not implemented by the native SQLite driver');
				}
				throw new QueryError('no such function: '.$name,1);
		}
	}
}

?>