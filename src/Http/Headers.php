<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Http;

final class Headers implements \IteratorAggregate , \Countable {
	private array $values = array();
	private array $names = array();

	public function __construct(iterable $headers = array()){
		foreach($headers as $name => $value){
			if(is_int($name) and is_array($value)){
				$this->add(strval($value[0]),strval($value[1]));
			} else {
				foreach(is_array($value) ? $value : array($value) as $item){
					$this->add(strval($name),strval($item));
				}
			}
		}
	}
	public static function from(self | iterable $headers) : self {
		return $headers instanceof self ? clone $headers : new self($headers);
	}
	private static function check(string $name,string $value) : string {
		if(preg_match('/^[!#$%&\'*+\-.^_`|~0-9a-zA-Z]+$/',$name) !== 1){
			throw new \InvalidArgumentException('Invalid header name');
		}
		if(preg_match('/[\x00\r\n]/',$value)){
			throw new \InvalidArgumentException('The value of the header '.$name.' contains forbidden characters');
		}
		return trim($value,"\t ");
	}
	public function set(string $name,string | int | float | array $value) : self {
		$key = strtolower($name);
		$this->values[$key] = array();
		foreach(is_array($value) ? $value : array($value) as $item){
			$this->values[$key] []= self::check($name,strval($item));
		}
		$this->names[$key] = $name;
		return $this;
	}
	public function add(string $name,string | int | float $value) : self {
		$key = strtolower($name);
		$this->values[$key] []= self::check($name,strval($value));
		$this->names[$key] ??= $name;
		return $this;
	}
	public function default(string $name,string | int | float $value) : self {
		return $this->has($name) ? $this : $this->set($name,$value);
	}
	public function get(string $name,? string $default = null) : ? string {
		$values = $this->values[strtolower($name)] ?? null;
		return empty($values) ? $default : implode(strtolower($name) === 'cookie' ? '; ' : ', ',$values);
	}
	public function first(string $name,? string $default = null) : ? string {
		return $this->values[strtolower($name)][0] ?? $default;
	}
	public function all(string $name) : array {
		return $this->values[strtolower($name)] ?? array();
	}
	public function tokens(string $name) : array {
		$tokens = array();
		foreach($this->all($name) as $value){
			foreach(explode(chr(44),$value) as $token){
				$token = strtolower(trim($token));
				$token === strval(null) || $tokens []= $token;
			}
		}
		return $tokens;
	}
	public function contains(string $name,string $token) : bool {
		return in_array(strtolower($token),$this->tokens($name),true);
	}
	public function has(string $name) : bool {
		return empty($this->values[strtolower($name)]) === false;
	}
	public function remove(string ...$names) : self {
		foreach($names as $name){
			unset($this->values[strtolower($name)],$this->names[strtolower($name)]);
		}
		return $this;
	}
	public function merge(self | iterable $headers) : self {
		foreach(self::from($headers)->toArray() as $name => $values){
			$this->set($name,$values);
		}
		return $this;
	}
	public function pairs(bool $lower = false) : array {
		$pairs = array();
		foreach($this->values as $key => $values){
			foreach($values as $value){
				$pairs []= array($lower ? $key : $this->names[$key],$value);
			}
		}
		return $pairs;
	}
	public function toArray() : array {
		$headers = array();
		foreach($this->values as $key => $values){
			$headers[$this->names[$key]] = $values;
		}
		return $headers;
	}
	public function size() : int {
		$size = 0;
		foreach($this->values as $key => $values){
			foreach($values as $value){
				$size += strlen($key) + strlen($value) + 32;
			}
		}
		return $size;
	}
	public function getIterator() : \Generator {
		foreach($this->pairs() as list($name,$value)){
			yield $name => $value;
		}
	}
	public function count() : int {
		return array_sum(array_map(count(...),$this->values));
	}
	public function __toString() : string {
		$lines = strval(null);
		foreach($this->pairs() as list($name,$value)){
			$lines .= $name.': '.$value."\r\n";
		}
		return $lines;
	}
	public static function parameters(string $value) : array {
		$result = array();
		preg_match_all('/(?:^|[;,])\s*([^=;,\s]+)\s*(?:=\s*(?:"((?:[^"\\\\]|\\\\.)*)"|([^;,]*)))?/',$value,$matches,PREG_SET_ORDER);
		foreach($matches as $index => $match){
			$name = strtolower($match[1]);
			if($index === 0 and isset($match[2]) === false and isset($match[3]) === false){
				$result[0] = $name;
			} else {
				$result[$name] = isset($match[3]) ? trim($match[3]) : stripslashes($match[2] ?? strval(null));
			}
		}
		return $result;
	}
	public static function date(? int $time = null) : string {
		return gmdate('D, d M Y H:i:s',$time ?? time()).' GMT';
	}
}

?>