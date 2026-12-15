<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Database\SQLite;

use Tak\Asyncio\Database\Errors\QueryError;

final class Btree {
	public const int INTERIOR_INDEX = 2;
	public const int INTERIOR_TABLE = 5;
	public const int LEAF_INDEX = 10;
	public const int LEAF_TABLE = 13;

	private array $parsed = array();

	public function __construct(private readonly Pager $pager){
	}
	private static function corrupt() : QueryError {
		return new QueryError('database disk image is malformed',11);
	}
	private static function child(string $cell) : int {
		return unpack('N',$cell)[1];
	}
	public function local(int $size,bool $table) : int {
		$usable = $this->pager->usable;
		$maximum = $table ? $usable - 35 : intdiv(($usable - 12) * 64,255) - 23;
		if($size <= $maximum){
			return $size;
		}
		$minimum = intdiv(($usable - 12) * 32,255) - 23;
		$keep = $minimum + ($size - $minimum) % ($usable - 4);
		return $keep <= $maximum ? $keep : $minimum;
	}
	private function length(string $data,int $offset,int $type) : int {
		$start = $offset;
		if($type === self::INTERIOR_TABLE){
			$offset += 4;
			Record::read($data,$offset);
			return $offset - $start;
		}
		if($type === self::INTERIOR_INDEX){
			$offset += 4;
		}
		$size = Record::read($data,$offset);
		if($type === self::LEAF_TABLE){
			Record::read($data,$offset);
		}
		$local = $this->local($size,$type === self::LEAF_TABLE);
		return $offset - $start + $local + ($local < $size ? 4 : 0);
	}
	public function payload(string $cell,int $type) : string {
		$offset = $type === self::INTERIOR_INDEX ? 4 : 0;
		$size = Record::read($cell,$offset);
		if($type === self::LEAF_TABLE){
			Record::read($cell,$offset);
		}
		$local = $this->local($size,$type === self::LEAF_TABLE);
		if($local >= $size){
			return substr($cell,$offset,$size);
		}
		$data = substr($cell,$offset,$local);
		$next = unpack('N',$cell,$offset + $local)[1];
		$usable = $this->pager->usable;
		$guard = 0;
		while($next !== 0 and strlen($data) < $size){
			$page = $this->pager->get($next);
			$next = unpack('N',$page)[1];
			$data .= substr($page,4,min($usable - 4,$size - strlen($data)));
			if(++$guard > $this->pager->count){
				throw self::corrupt();
			}
		}
		if(strlen($data) !== $size){
			throw self::corrupt();
		}
		return $data;
	}
	private function release(string $cell,int $type) : void {
		if($type === self::INTERIOR_TABLE){
			return;
		}
		$offset = $type === self::INTERIOR_INDEX ? 4 : 0;
		$size = Record::read($cell,$offset);
		if($type === self::LEAF_TABLE){
			Record::read($cell,$offset);
		}
		$local = $this->local($size,$type === self::LEAF_TABLE);
		if($local < $size){
			$next = unpack('N',$cell,$offset + $local)[1];
			$remaining = $size - $local;
			while($next !== 0 and $remaining > 0){
				$following = unpack('N',$this->pager->get($next))[1];
				$this->pager->free($next);
				$next = $following;
				$remaining -= $this->pager->usable - 4;
			}
		}
	}
	private function cell(string $payload,bool $table,int $rowid = 0) : string {
		$size = strlen($payload);
		$head = Record::varint($size).($table ? Record::varint($rowid) : strval(null));
		$local = $this->local($size,$table);
		if($local >= $size){
			return $head.$payload;
		}
		$chunks = str_split(substr($payload,$local),$this->pager->usable - 4);
		$pages = array();
		foreach($chunks as $chunk){
			$pages []= $this->pager->allocate();
		}
		foreach($chunks as $index => $chunk){
			$this->pager->set($pages[$index],str_pad(pack('N',$pages[$index + 1] ?? 0).$chunk,$this->pager->pageSize,chr(0)));
		}
		return $head.substr($payload,0,$local).pack('N',$pages[0]);
	}
	public function load(int $number) : array {
		$data = $this->pager->get($number);
		if(isset($this->parsed[$number]) and $this->parsed[$number][0] === $data){
			return $this->parsed[$number][1];
		}
		$offset = $number === 1 ? 100 : 0;
		$type = ord($data[$offset]);
		if($type !== self::LEAF_TABLE and $type !== self::INTERIOR_TABLE and $type !== self::LEAF_INDEX and $type !== self::INTERIOR_INDEX){
			throw self::corrupt();
		}
		$count = unpack('n',$data,$offset + 3)[1];
		$start = $offset + ($type < 8 ? 12 : 8);
		$usable = $this->pager->usable;
		if($start + $count * 2 > $usable){
			throw self::corrupt();
		}
		$cells = array();
		$keys = array();
		foreach($count > 0 ? unpack('n*',substr($data,$start,$count * 2)) : array() as $pointer){
			if($pointer < $start + $count * 2 or $pointer > $usable - 4){
				throw self::corrupt();
			}
			$cell = substr($data,$pointer,$this->length($data,$pointer,$type));
			$cells []= $cell;
			if($type === self::LEAF_TABLE){
				$position = 0;
				Record::read($cell,$position);
				$keys []= Record::read($cell,$position);
			} else if($type === self::INTERIOR_TABLE){
				$position = 4;
				$keys []= Record::read($cell,$position);
			} else {
				try {
					$keys []= Record::decode($this->payload($cell,$type));
				} catch(\UnexpectedValueException){
					throw self::corrupt();
				}
			}
		}
		$page = array('type'=>$type,'cells'=>$cells,'keys'=>$keys,'right'=>$type < 8 ? unpack('N',$data,$offset + 8)[1] : 0);
		if(count($this->parsed) > 256){
			$this->parsed = array();
		}
		$this->parsed[$number] = array($data,$page);
		return $page;
	}
	private function save(int $number,array $page) : void {
		$usable = $this->pager->usable;
		$position = $usable;
		$pointers = strval(null);
		$body = array();
		foreach($page['cells'] as $cell){
			$size = max(4,strlen($cell));
			$position -= $size;
			$pointers .= pack('n',$position);
			$body []= $size === strlen($cell) ? $cell : str_pad($cell,$size,chr(0));
		}
		$head = $number === 1 ? substr($this->pager->get(1),0,100) : strval(null);
		$head .= chr($page['type']).pack('nnnC',0,count($page['cells']),$position === 65536 ? 0 : $position,0);
		$head .= $page['type'] < 8 ? pack('N',$page['right']) : strval(null);
		$head .= $pointers;
		if(strlen($head) > $position){
			throw new \LogicException('The page content does not fit');
		}
		$data = $head.str_repeat(chr(0),$position - strlen($head)).implode(array_reverse($body)).str_repeat(chr(0),$this->pager->pageSize - $usable);
		$this->pager->set($number,$data);
		$this->parsed[$number] = array($data,$page);
	}
	private function fits(int $number,array $page) : bool {
		$space = $this->pager->usable - ($number === 1 ? 100 : 0) - ($page['type'] < 8 ? 12 : 8);
		foreach($page['cells'] as $cell){
			$space -= max(4,strlen($cell)) + 2;
		}
		return $space >= 0;
	}
	private static function blank(int $type) : array {
		return array('type'=>$type,'cells'=>array(),'keys'=>array(),'right'=>0);
	}
	public function create(bool $table) : int {
		$number = $this->pager->allocate();
		$this->save($number,self::blank($table ? self::LEAF_TABLE : self::LEAF_INDEX));
		return $number;
	}
	public function clear(int $root,bool $free,int $depth = 0) : void {
		$page = $this->load($root);
		if($depth > 64){
			throw self::corrupt();
		}
		foreach($page['cells'] as $cell){
			$this->release($cell,$page['type']);
			if($page['type'] < 8){
				$this->clear(self::child($cell),true,$depth + 1);
			}
		}
		if($page['type'] < 8){
			$this->clear($page['right'],true,$depth + 1);
		}
		if($free){
			unset($this->parsed[$root]);
			$this->pager->free($root);
		} else {
			$this->save($root,self::blank($page['type'] === self::INTERIOR_TABLE || $page['type'] === self::LEAF_TABLE ? self::LEAF_TABLE : self::LEAF_INDEX));
		}
	}
	private function split(array $page,bool $append) : array {
		$type = $page['type'];
		$cells = $page['cells'];
		$keys = $page['keys'];
		$count = count($cells);
		$capacity = $this->pager->usable - ($type < 8 ? 12 : 8);
		$consume = $type !== self::LEAF_TABLE;
		if($append and $consume === false and $count > 1){
			$groups = array(range(0,$count - 2),array($count - 1));
			$dividers = array($count - 2);
		} else {
			$sizes = array();
			foreach($cells as $cell){
				$sizes []= max(4,strlen($cell)) + 2;
			}
			$total = array_sum($sizes);
			for($parts = max(2,intdiv($total + $capacity - 1,$capacity));;$parts++){
				$target = $parts > $count ? 0 : $total / $parts;
				$groups = array(array());
				$dividers = array();
				$used = 0;
				$valid = true;
				for($i = 0;$i < $count;$i++){
					if($used > 0 and ($used + $sizes[$i] > $capacity or $used >= $target) and ($consume === false or $i < $count - 1)){
						$groups []= array();
						$used = 0;
						if($consume){
							$dividers []= $i;
							continue;
						} else {
							$dividers []= $i - 1;
						}
					}
					$groups[count($groups) - 1] []= $i;
					$used += $sizes[$i];
					if($used > $capacity){
						$valid = false;
						break;
					}
				}
				if($valid and count($groups) > 1 and empty($groups[count($groups) - 1]) === false){
					break;
				} else if($parts > $count + 1){
					throw new \LogicException('The page could not be split');
				}
			}
		}
		$pages = array();
		$above = array();
		foreach($groups as $index => $group){
			$piece = array('type'=>$type,'cells'=>array(),'keys'=>array(),'right'=>0);
			foreach($group as $i){
				$piece['cells'] []= $cells[$i];
				$piece['keys'] []= $keys[$i];
			}
			if(array_key_exists($index,$dividers)){
				$divider = $dividers[$index];
				if($type < 8){
					$piece['right'] = self::child($cells[$divider]);
				}
				$above []= match($type){
					self::LEAF_TABLE , self::INTERIOR_TABLE => $keys[$divider],
					self::LEAF_INDEX => array($cells[$divider],$keys[$divider]),
					self::INTERIOR_INDEX => array(substr($cells[$divider],4),$keys[$divider])
				};
			} else {
				$piece['right'] = $page['right'];
			}
			$pages []= $piece;
		}
		return array($pages,$above);
	}
	private function put(array $trail,int $number,array $page,bool $append = false) : void {
		if($this->fits($number,$page)){
			$this->save($number,$page);
			return;
		}
		if(empty($trail)){
			$child = $this->pager->allocate();
			$root = self::blank($page['type'] === self::LEAF_TABLE || $page['type'] === self::INTERIOR_TABLE ? self::INTERIOR_TABLE : self::INTERIOR_INDEX);
			$root['right'] = $child;
			$this->save($number,$root);
			$trail = array(array($number,0));
			$number = $child;
			if($this->fits($number,$page)){
				$this->save($number,$page);
				return;
			}
		}
		list($parent,$slot) = array_pop($trail);
		list($pieces,$dividers) = $this->split($page,$append);
		$last = array_pop($pieces);
		$cells = array();
		$keys = array();
		foreach($pieces as $index => $piece){
			$fresh = $this->pager->allocate();
			$this->save($fresh,$piece);
			$divider = $dividers[$index];
			if(is_array($divider)){
				$cells []= pack('N',$fresh).$divider[0];
				$keys []= $divider[1];
			} else {
				$cells []= pack('N',$fresh).Record::varint($divider);
				$keys []= $divider;
			}
		}
		$this->save($number,$last);
		$above = $this->load($parent);
		array_splice($above['cells'],$slot,0,$cells);
		array_splice($above['keys'],$slot,0,$keys);
		$this->put($trail,$parent,$above);
	}
	private function prune(array $trail,int $number) : array {
		$orphans = array();
		list($parent,$slot) = array_pop($trail);
		unset($this->parsed[$number]);
		$this->pager->free($number);
		$page = $this->load($parent);
		$count = count($page['cells']);
		if($count === 0){
			$this->save($parent,self::blank($page['type'] === self::INTERIOR_TABLE ? self::LEAF_TABLE : self::LEAF_INDEX));
			return $orphans;
		}
		if($slot >= $count){
			$slot = $count - 1;
			$page['right'] = self::child($page['cells'][$slot]);
		}
		if($page['type'] === self::INTERIOR_INDEX){
			$orphans []= array(substr($page['cells'][$slot],4),$page['keys'][$slot]);
		}
		array_splice($page['cells'],$slot,1);
		array_splice($page['keys'],$slot,1);
		$this->save($parent,$page);
		$this->shrink($trail,$parent);
		return $orphans;
	}
	private function shrink(array $trail,int $number) : void {
		$page = $this->load($number);
		if($page['type'] > 8 or count($page['cells']) > 0){
			return;
		}
		$child = $page['right'];
		if(empty($trail)){
			$below = $this->load($child);
			if($this->fits($number,$below)){
				$this->save($number,$below);
				unset($this->parsed[$child]);
				$this->pager->free($child);
			}
			return;
		}
		list($parent,$slot) = array_pop($trail);
		$above = $this->load($parent);
		$count = count($above['cells']);
		unset($this->parsed[$number]);
		if($count === 0){
			$above['right'] = $child;
			$this->save($parent,$above);
			$this->pager->free($number);
			$this->shrink($trail,$parent);
			return;
		}
		if($slot < $count){
			$sibling = $slot + 1 < $count ? self::child($above['cells'][$slot + 1]) : $above['right'];
			$separator = $above['cells'][$slot];
			$key = $above['keys'][$slot];
			array_splice($above['cells'],$slot,1);
			array_splice($above['keys'],$slot,1);
			$this->save($parent,$above);
			$this->pager->free($number);
			$next = $this->load($sibling);
			array_unshift($next['cells'],pack('N',$child).substr($separator,4));
			array_unshift($next['keys'],$key);
			$this->put(array_merge($trail,array(array($parent,$slot))),$sibling,$next);
		} else {
			$separator = $above['cells'][$count - 1];
			$key = $above['keys'][$count - 1];
			$sibling = self::child($separator);
			array_splice($above['cells'],$count - 1,1);
			array_splice($above['keys'],$count - 1,1);
			$above['right'] = $sibling;
			$this->save($parent,$above);
			$this->pager->free($number);
			$next = $this->load($sibling);
			$next['cells'] []= pack('N',$next['right']).substr($separator,4);
			$next['keys'] []= $key;
			$next['right'] = $child;
			$this->put(array_merge($trail,array(array($parent,$count - 1))),$sibling,$next);
		}
		$this->shrink($trail,$parent);
	}
	private function descend(int $root,int $rowid) : array {
		$trail = array();
		$number = $root;
		$rightmost = true;
		while(true){
			$page = $this->load($number);
			$keys = $page['keys'];
			$low = 0;
			$high = count($keys);
			while($low < $high){
				$middle = ($low + $high) >> 1;
				if($keys[$middle] < $rowid){
					$low = $middle + 1;
				} else {
					$high = $middle;
				}
			}
			if($page['type'] === self::LEAF_TABLE){
				return array($trail,$number,$page,$low,$rightmost);
			} else if($page['type'] !== self::INTERIOR_TABLE or count($trail) > 64){
				throw self::corrupt();
			}
			$trail []= array($number,$low);
			if($low < count($keys)){
				$rightmost = false;
				$number = self::child($page['cells'][$low]);
			} else {
				$number = $page['right'];
			}
		}
	}
	public function find(int $root,int $rowid) : ? string {
		list(,,$page,$index) = $this->descend($root,$rowid);
		if($index < count($page['keys']) and $page['keys'][$index] === $rowid){
			return $this->payload($page['cells'][$index],self::LEAF_TABLE);
		}
		return null;
	}
	public function maximum(int $root) : ? int {
		$number = $root;
		for($depth = 0;$depth < 64;$depth++){
			$page = $this->load($number);
			if($page['type'] === self::LEAF_TABLE){
				return empty($page['keys']) ? null : $page['keys'][count($page['keys']) - 1];
			}
			$number = $page['right'];
		}
		throw self::corrupt();
	}
	public function insert(int $root,int $rowid,string $payload) : void {
		list($trail,$number,$page,$index,$rightmost) = $this->descend($root,$rowid);
		$cell = $this->cell($payload,true,$rowid);
		$append = false;
		if($index < count($page['keys']) and $page['keys'][$index] === $rowid){
			$this->release($page['cells'][$index],self::LEAF_TABLE);
			$page['cells'][$index] = $cell;
		} else {
			$append = ($rightmost and $index === count($page['keys']));
			array_splice($page['cells'],$index,0,array($cell));
			array_splice($page['keys'],$index,0,array($rowid));
		}
		$this->put($trail,$number,$page,$append);
	}
	public function remove(int $root,int $rowid) : bool {
		list($trail,$number,$page,$index) = $this->descend($root,$rowid);
		if($index >= count($page['keys']) or $page['keys'][$index] !== $rowid){
			return false;
		}
		$this->release($page['cells'][$index],self::LEAF_TABLE);
		array_splice($page['cells'],$index,1);
		array_splice($page['keys'],$index,1);
		if(empty($page['cells']) === false or empty($trail)){
			$this->save($number,$page);
		} else {
			$this->prune($trail,$number);
		}
		return true;
	}
	public function scan(int $root) : \Generator {
		$stack = array(array($root,0));
		while($stack){
			list($number,$index) = array_pop($stack);
			$page = $this->load($number);
			if($page['type'] === self::LEAF_TABLE){
				foreach($page['cells'] as $position => $cell){
					yield $page['keys'][$position] => $this->payload($cell,self::LEAF_TABLE);
				}
			} else if($page['type'] === self::INTERIOR_TABLE and count($stack) < 64){
				$count = count($page['cells']);
				if($index <= $count){
					$stack []= array($number,$index + 1);
					$stack []= array($index < $count ? self::child($page['cells'][$index]) : $page['right'],0);
				}
			} else {
				throw self::corrupt();
			}
		}
	}
	private static function bound(array $keys,array $key) : int {
		$low = 0;
		$high = count($keys);
		while($low < $high){
			$middle = ($low + $high) >> 1;
			if(Record::order($keys[$middle],$key) < 0){
				$low = $middle + 1;
			} else {
				$high = $middle;
			}
		}
		return $low;
	}
	private function probe(int $root,array $key) : array {
		$trail = array();
		$number = $root;
		while(true){
			$page = $this->load($number);
			if($page['type'] !== self::LEAF_INDEX and $page['type'] !== self::INTERIOR_INDEX or count($trail) > 64){
				throw self::corrupt();
			}
			$keys = $page['keys'];
			$low = self::bound($keys,$key);
			$found = ($low < count($keys) and count($keys[$low]) === count($key) and Record::order($keys[$low],$key) === 0);
			if($page['type'] === self::LEAF_INDEX or $found){
				return array($trail,$number,$page,$low,$found);
			}
			$trail []= array($number,$low);
			$number = $low < count($keys) ? self::child($page['cells'][$low]) : $page['right'];
		}
	}
	public function add(int $root,array $key,? string $payload,? string $cell = null) : void {
		list($trail,$number,$page,$index,$found) = $this->probe($root,$key);
		if($found){
			return;
		}
		$cell ??= $this->cell(strval($payload),false);
		array_splice($page['cells'],$index,0,array($cell));
		array_splice($page['keys'],$index,0,array($key));
		$this->put($trail,$number,$page);
	}
	public function drop(int $root,array $key,bool $keep = false) : bool {
		list($trail,$number,$page,$index,$found) = $this->probe($root,$key);
		if($found === false){
			return false;
		}
		$moved = null;
		if($page['type'] === self::INTERIOR_INDEX){
			$below = $this->load(self::child($page['cells'][$index]));
			for($depth = 0;$below['type'] === self::INTERIOR_INDEX;$depth++){
				$below = $this->load($below['right']);
				if($depth > 64){
					throw self::corrupt();
				}
			}
			$last = count($below['cells']) - 1;
			if($last < 0){
				throw self::corrupt();
			}
			$moved = array($below['cells'][$last],$below['keys'][$last]);
			$this->drop($root,$moved[1],true);
			list($trail,$number,$page,$index,$found) = $this->probe($root,$key);
			if($found === false){
				throw self::corrupt();
			}
		}
		$keep or $this->release($page['cells'][$index],$page['type']);
		if($page['type'] === self::INTERIOR_INDEX){
			$page['cells'][$index] = substr($page['cells'][$index],0,4).$moved[0];
			$page['keys'][$index] = $moved[1];
			$this->put($trail,$number,$page);
			return true;
		}
		array_splice($page['cells'],$index,1);
		array_splice($page['keys'],$index,1);
		$orphans = array();
		if(empty($page['cells']) === false or empty($trail)){
			$this->save($number,$page);
		} else {
			$orphans = $this->prune($trail,$number);
		}
		foreach($orphans as $orphan){
			$this->add($root,$orphan[1],null,$orphan[0]);
		}
		if(is_null($moved) === false){
			$this->add($root,$moved[1],null,$moved[0]);
		}
		return true;
	}
	public function range(int $root,array $prefix = array()) : \Generator {
		$stack = array();
		$number = $root;
		while(true){
			$page = $this->load($number);
			if($page['type'] !== self::LEAF_INDEX and $page['type'] !== self::INTERIOR_INDEX or count($stack) > 64){
				throw self::corrupt();
			}
			$low = self::bound($page['keys'],$prefix);
			$stack []= array($number,$low);
			if($page['type'] === self::LEAF_INDEX){
				break;
			}
			$number = $low < count($page['keys']) ? self::child($page['cells'][$low]) : $page['right'];
		}
		while($stack){
			list($number,$index) = array_pop($stack);
			$page = $this->load($number);
			$count = count($page['keys']);
			if($page['type'] === self::LEAF_INDEX){
				for(;$index < $count;$index++){
					yield $page['keys'][$index];
				}
			} else if($index < $count){
				yield $page['keys'][$index];
				$stack []= array($number,$index + 1);
				$child = $index + 1 < $count ? self::child($page['cells'][$index + 1]) : $page['right'];
				while(true){
					$below = $this->load($child);
					$stack []= array($child,0);
					if($below['type'] === self::LEAF_INDEX){
						break;
					} else if(count($stack) > 64){
						throw self::corrupt();
					}
					$child = count($below['cells']) > 0 ? self::child($below['cells'][0]) : $below['right'];
				}
			}
		}
	}
}

?>