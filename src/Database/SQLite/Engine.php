<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Database\SQLite;

use Tak\Asyncio\Database\Errors\QueryError;

use Tak\Asyncio\Database\Errors\UnsupportedError;

use function Tak\Asyncio\delay;

final class Engine {
	public const array WRITES = array('insert','update','delete','create_table','create_index','drop','alter');
	public const array ROWIDS = array('rowid','oid','_rowid_');

	private Pager $pager;
	private Btree $tree;
	private ? array $schema = null;
	private int $cookie = -1;
	private bool $explicit = false;
	private bool $implicit = false;
	private array $savepoints = array();
	private array $prepared = array();
	private array $parameters = array();
	private array $aggregates = array();
	private array $states = array();
	private array $outputs = array();
	private int $changes = 0;
	private int $total = 0;
	private int $insertId = 0;
	private int $ticks = 0;
	private bool $interrupted = false;

	public function __construct(string $path,bool $readonly = false,float $busy = 5,bool $synchronous = true,int $pageSize = 4096,int $cacheSize = 2000,private readonly int $slice = 2048){
		$this->pager = new Pager($path,$readonly,$busy,$synchronous,$pageSize,$cacheSize);
		$this->tree = new Btree($this->pager);
	}
	public function open() : void {
		$this->pager->open();
		$this->pager->begin(false);
		$this->pager->rollback();
	}
	public function close() : void {
		$this->explicit = false;
		$this->savepoints = array();
		$this->schema = null;
		$this->pager->close();
	}
	public function isOpen() : bool {
		return $this->pager->isOpen();
	}
	public function inTransaction() : bool {
		return $this->explicit;
	}
	public function interrupt() : void {
		$this->interrupted = true;
	}
	public function getPager() : Pager {
		return $this->pager;
	}
	public function prepare(string $sql) : array {
		if(array_key_exists($sql,$this->prepared) === false){
			if(count($this->prepared) >= 256){
				array_shift($this->prepared);
			}
			$this->prepared[$sql] = Parser::parse($sql);
		}
		return $this->prepared[$sql];
	}
	public function execute(string $sql,array $parameters = array()) : \Generator {
		foreach($this->prepare($sql) as $statement){
			try {
				yield from $this->statement($statement,array_map(Expression::bind(...),array_values($parameters)));
			} catch(QueryError $error){
				throw is_null($error->query) ? new QueryError($error->getMessage(),$error->getCode(),$error->state,$sql,$error->details,$error) : $error;
			}
		}
	}
	private function statement(array $statement,array $parameters) : \Generator {
		$this->parameters = $parameters;
		$this->interrupted = false;
		$kind = $statement['kind'];
		if(in_array($kind,array('begin','commit','rollback','savepoint','release'),true)){
			$this->control($statement);
			yield 'result' => array(0,null,null);
			return;
		}
		$write = (in_array($kind,self::WRITES,true) or ($kind === 'pragma' and is_null($statement['value']) === false and in_array($statement['name'],array('user_version','application_id'),true)));
		$auto = $this->explicit === false;
		$this->pager->begin($write);
		$mark = ($auto === false and $write) ? $this->pager->savepoint() : null;
		$finished = false;
		try {
			if($write and $this->pager->count === 0){
				$this->pager->initialize();
			}
			$this->refresh();
			yield from match($kind){
				'select' => $this->select($statement),
				'insert' => $this->insert($statement),
				'update' => $this->update($statement),
				'delete' => $this->delete($statement),
				'create_table' => $this->createTable($statement),
				'create_index' => $this->createIndex($statement),
				'drop' => $this->drop($statement),
				'alter' => $this->alter($statement),
				'pragma' => $this->pragma($statement)
			};
			$finished = true;
			if($auto){
				$this->pager->commit();
			}
		} finally {
			if($finished === false){
				$this->schema = null;
				if($auto){
					$this->pager->rollback();
				} else if(is_null($mark) === false){
					$this->pager->restore($mark);
				}
			}
		}
	}
	private function control(array $statement) : void {
		switch($statement['kind']){
			case 'begin':
				if($this->explicit){
					throw new QueryError('cannot start a transaction within a transaction',1);
				}
				if($statement['mode'] !== 'DEFERRED'){
					$this->pager->begin(true);
				}
				$this->explicit = true;
				$this->implicit = false;
				$this->savepoints = array();
				break;
			case 'commit':
				if($this->explicit === false){
					throw new QueryError('cannot commit - no transaction is active',1);
				}
				$this->explicit = false;
				$this->savepoints = array();
				try {
					$this->pager->commit();
				} catch(\Throwable $error){
					$this->schema = null;
					throw $error;
				}
				break;
			case 'rollback':
				if(is_null($statement['savepoint'])){
					if($this->explicit === false){
						throw new QueryError('cannot rollback - no transaction is active',1);
					}
					$this->explicit = false;
					$this->savepoints = array();
					$this->schema = null;
					$this->pager->rollback();
				} else {
					$position = $this->savepoint($statement['savepoint']);
					$this->pager->restore($this->savepoints[$position][1]);
					$this->savepoints = array_slice($this->savepoints,0,$position + 1);
					$this->schema = null;
				}
				break;
			case 'savepoint':
				if($this->explicit === false){
					$this->explicit = true;
					$this->implicit = true;
					$this->savepoints = array();
				}
				$this->pager->begin(false);
				$this->savepoints []= array(strtolower($statement['name']),$this->pager->savepoint());
				break;
			case 'release':
				$position = $this->savepoint($statement['name']);
				$this->savepoints = array_slice($this->savepoints,0,$position);
				if($position === 0 and $this->implicit){
					$this->explicit = false;
					$this->implicit = false;
					$this->pager->commit();
				}
				break;
		}
	}
	private function savepoint(string $name) : int {
		for($position = count($this->savepoints) - 1;$position >= 0;$position--){
			if($this->savepoints[$position][0] === strtolower($name)){
				return $position;
			}
		}
		throw new QueryError('no such savepoint: '.$name,1);
	}
	private function refresh() : void {
		$cookie = $this->pager->field(40);
		if(is_null($this->schema) or $cookie !== $this->cookie){
			$this->load();
			$this->cookie = $cookie;
		}
	}
	private function compact() : bool {
		return $this->pager->field(44) >= 4;
	}
	private function bump() : void {
		$this->pager->store(40,($this->pager->field(40) + 1) & 0xffffffff);
		$this->schema = null;
	}
	private function register(string $type,string $name,string $table,int $root,? string $sql) : int {
		$rowid = ($this->tree->maximum(1) ?? 0) + 1;
		$this->tree->insert(1,$rowid,Record::encode(array($type,$name,$table,$root,$sql),$this->compact()));
		return $rowid;
	}
	private function load() : void {
		$master = array('name'=>'sqlite_master','root'=>1,'master'=>0,'sql'=>null,'close'=>0,'rowid'=>null,'indexes'=>array(),'expected'=>array(),'matched'=>0,'locked'=>'The schema table can not be modified directly','broken'=>null,'autoincrement'=>false,'checks'=>array(),'columns'=>array(),'names'=>array());
		foreach(array('type'=>'TEXT','name'=>'TEXT','tbl_name'=>'TEXT','rootpage'=>'INT','sql'=>'TEXT') as $name => $type){
			$master['names'][$name] = count($master['columns']);
			$master['columns'] []= array('name'=>$name,'type'=>$type,'affinity'=>Record::affinity($type),'notnull'=>false,'default'=>null,'text'=>null,'value'=>null,'pk'=>0);
		}
		$tables = array('sqlite_master'=>$master);
		$views = array();
		$entries = array();
		if($this->pager->count > 0){
			foreach($this->tree->scan(1) as $rowid => $payload){
				$entries []= array_merge(array($rowid),array_pad(Record::decode($payload),5,null));
			}
		}
		foreach($entries as list($rowid,$type,$name,$owner,$root,$sql)){
			if($type === 'table'){
				try {
					$tables[strtolower(strval($name))] = $this->define(Parser::table(strval($sql)),intval($root),$rowid);
				} catch(\Throwable $error){
					$tables[strtolower(strval($name))] = array_replace($master,array('name'=>strval($name),'root'=>intval($root),'master'=>$rowid,'columns'=>array(),'names'=>array(),'broken'=>'The definition of the table '.$name.' could not be understood ( '.$error->getMessage().' )'));
				}
			} else if($type === 'view'){
				$views[strtolower(strval($name))] = true;
			}
		}
		$indexes = array();
		foreach($entries as list($rowid,$type,$name,$owner,$root,$sql)){
			$key = strtolower(strval($owner));
			if(array_key_exists($key,$tables) === false or $key === 'sqlite_master'){
				continue;
			}
			if($type === 'trigger'){
				$tables[$key]['locked'] ??= 'The table '.$owner.' has triggers , which the native SQLite driver can not run';
			} else if($type === 'index'){
				$index = array('name'=>strval($name),'root'=>intval($root),'master'=>$rowid,'columns'=>array(),'unique'=>false,'origin'=>'c');
				$reason = null;
				if(is_null($sql)){
					$number = intval(substr(strrchr(strval($name),chr(95)),1)) - 1;
					$expected = $tables[$key]['expected'][$number] ?? null;
					if(str_starts_with(strval($name),'sqlite_autoindex_') === false or is_null($expected) or $expected['usable'] === false){
						$reason = 'The automatic index '.$name.' could not be matched to a supported constraint';
					} else {
						$index = array_replace($index,array('columns'=>$expected['columns'],'unique'=>true,'origin'=>$expected['primary'] ? 'pk' : 'u'));
						$tables[$key]['matched']++;
					}
				} else {
					try {
						$definition = Parser::index(strval($sql));
						$index['unique'] = $definition['unique'];
						foreach($definition['columns'] as list($column,$collation,$descending)){
							$position = is_null($column) ? null : ($tables[$key]['names'][strtolower($column)] ?? null);
							if(is_null($position) or $descending or (is_null($collation) === false and $collation !== 'BINARY')){
								$reason = 'The index '.$name.' uses expressions , collations or descending columns';
							} else {
								$index['columns'] []= $position;
							}
						}
						if($definition['partial']){
							$reason = 'The index '.$name.' is a partial index';
						}
					} catch(\Throwable $error){
						$reason = 'The definition of the index '.$name.' could not be understood';
					}
				}
				if(is_null($reason)){
					$tables[$key]['indexes'] []= $index;
				} else {
					$tables[$key]['locked'] ??= $reason.' , so the native SQLite driver refuses to modify the table';
				}
				$indexes[strtolower(strval($name))] = array($key,$index,is_null($sql));
			}
		}
		foreach($tables as $key => $table){
			if($key !== 'sqlite_master' and is_null($table['broken']) and $table['matched'] !== count($table['expected'])){
				$tables[$key]['locked'] ??= 'The automatic indexes of the table '.$table['name'].' could not be matched to its constraints';
			}
		}
		$this->schema = array('tables'=>$tables,'views'=>$views,'indexes'=>$indexes);
	}
	private function define(array $definition,int $root,int $master) : array {
		$table = array('name'=>$definition['name'],'root'=>$root,'master'=>$master,'sql'=>$definition['sql'],'close'=>$definition['close'],'rowid'=>null,'indexes'=>array(),'expected'=>array(),'matched'=>0,'locked'=>null,'broken'=>null,'autoincrement'=>false,'checks'=>array(),'columns'=>array(),'names'=>array());
		$checks = $definition['checks'];
		foreach($definition['columns'] as $index => $column){
			$key = strtolower($column['name']);
			if(array_key_exists($key,$table['names'])){
				throw new QueryError('duplicate column name: '.$column['name'],1);
			}
			if($column['collation'] !== 'BINARY'){
				$table['broken'] ??= 'The table '.$table['name'].' uses the collation '.$column['collation'].' , which the native SQLite driver does not implement';
			}
			if($column['generated']){
				$table['broken'] ??= 'The table '.$table['name'].' has generated columns , which the native SQLite driver does not implement';
			}
			$affinity = Record::affinity($column['type']);
			$value = null;
			$constant = true;
			if(is_null($column['default']) === false){
				try {
					$value = Record::apply($this->evaluate($this->resolve($column['default'],array())),$affinity);
					$constant = $column['default'][0] === 'literal';
				} catch(\Throwable){
					$constant = false;
				}
			}
			$table['names'][$key] = $index;
			$table['columns'] []= array('name'=>$column['name'],'type'=>$column['type'],'affinity'=>$affinity,'notnull'=>$column['notnull'],'default'=>$column['default'],'text'=>$column['text'],'value'=>$constant ? $value : null,'pk'=>0);
			$table['autoincrement'] = ($table['autoincrement'] or $column['autoincrement']);
			$checks = array_merge($checks,$column['checks']);
		}
		if($definition['options']['rowid'] === false){
			$table['broken'] ??= 'The table '.$table['name'].' is a WITHOUT ROWID table , which the native SQLite driver does not implement';
		}
		if($definition['options']['strict']){
			$table['locked'] ??= 'The table '.$table['name'].' is a STRICT table , so the native SQLite driver refuses to modify it';
		}
		$primary = false;
		foreach($definition['uniques'] as $unique){
			$columns = array();
			$usable = true;
			foreach($unique['columns'] as $position => list($name,$collation,$descending)){
				$index = is_null($name) ? null : ($table['names'][strtolower($name)] ?? null);
				if(is_null($index)){
					throw new QueryError('no such column: '.strval($name),1);
				}
				$columns []= $index;
				if($unique['primary']){
					$table['columns'][$index]['pk'] = $position + 1;
				}
				if((is_null($collation) === false and $collation !== 'BINARY') or ($descending and (count($unique['columns']) > 1 or $unique['primary'] === false))){
					$usable = false;
				}
			}
			if($unique['primary']){
				if($primary){
					throw new QueryError('table "'.$table['name'].'" has more than one primary key',1);
				}
				$primary = true;
				$descending = $unique['columns'][0][2];
				if(count($columns) === 1 and strtoupper($table['columns'][$columns[0]]['type']) === 'INTEGER' and ($descending === false or $definition['columns'][$columns[0]]['primary'] === false)){
					$table['rowid'] = $columns[0];
					continue;
				}
				if($descending and count($columns) === 1){
					$usable = false;
				}
			}
			foreach($table['expected'] as $existing){
				if($existing['columns'] === $columns){
					continue 2;
				}
			}
			$table['expected'] []= array('columns'=>$columns,'usable'=>$usable,'primary'=>$unique['primary']);
		}
		if($table['autoincrement'] and is_null($table['rowid'])){
			throw new QueryError('AUTOINCREMENT is only allowed on an INTEGER PRIMARY KEY',1);
		}
		$sources = array(strtolower($table['name'])=>$table);
		foreach($checks as $check){
			try {
				$table['checks'] []= $this->resolve($check,$sources);
			} catch(UnsupportedError $error){
				$table['locked'] ??= 'A CHECK constraint of the table '.$table['name'].' can not be evaluated ( '.$error->getMessage().' )';
			}
		}
		return $table;
	}
	private function table(string $name) : array {
		$key = strtolower($name);
		$key = in_array($key,array('sqlite_schema','sqlite_temp_master','sqlite_temp_schema'),true) ? 'sqlite_master' : $key;
		if(array_key_exists($key,$this->schema['tables']) === false){
			if(array_key_exists($key,$this->schema['views'])){
				throw new UnsupportedError('Views are not supported by the native SQLite driver');
			}
			throw new QueryError('no such table: '.$name,1);
		}
		$table = $this->schema['tables'][$key];
		if(is_null($table['broken']) === false){
			throw new UnsupportedError($table['broken']);
		}
		return $table;
	}
	private function writable(string $name) : array {
		$table = $this->table($name);
		if($table['root'] === 1){
			throw new QueryError('table '.$name.' may not be modified',1);
		} else if(is_null($table['locked']) === false){
			throw new UnsupportedError($table['locked']);
		}
		return $table;
	}
	private function row(array $table,int $rowid,string $payload) : array {
		try {
			$values = Record::decode($payload);
		} catch(\UnexpectedValueException){
			throw new QueryError('database disk image is malformed',11);
		}
		$count = count($values);
		foreach($table['columns'] as $index => $column){
			if($index >= $count){
				$values[$index] = $column['value'];
			} else if($column['affinity'] === 'REAL' and is_int($values[$index])){
				$values[$index] = floatval($values[$index]);
			}
		}
		if(is_null($table['rowid']) === false){
			$values[$table['rowid']] = $rowid;
		}
		$values[-1] = $rowid;
		return $values;
	}
	private function tick() : void {
		if(++$this->ticks >= $this->slice){
			$this->ticks = 0;
			delay(0);
			if($this->interrupted){
				throw new QueryError('interrupted',9);
			}
		}
	}
	private static function conjuncts(? array $node) : array {
		if(is_null($node)){
			return array();
		} else if($node[0] === 'logic' and $node[1] === 'AND'){
			return array_merge(self::conjuncts($node[2]),self::conjuncts($node[3]));
		}
		return array($node);
	}
	private static function mentions(array $node) : bool {
		if(($node[0] ?? null) === 'field' or ($node[0] ?? null) === 'aggregate'){
			return true;
		}
		foreach($node as $part){
			if(is_array($part) and self::mentions($part)){
				return true;
			}
		}
		return false;
	}
	private function candidates(array $table,string $alias,? array $where) : \Generator {
		if($this->pager->count === 0){
			return;
		}
		$equalities = array();
		foreach(self::conjuncts($where) as $node){
			if($node[0] === 'binary' and $node[1] === chr(61)){
				foreach(array(array($node[2],$node[3]),array($node[3],$node[2])) as list($field,$other)){
					if($field[0] === 'field' and $field[1] === $alias and self::mentions($other) === false and self::affinity($other) === strval(null)){
						$equalities[$field[2]] ??= $other;
					}
				}
			}
		}
		$key = is_null($table['rowid']) ? -1 : $table['rowid'];
		if(array_key_exists($key,$equalities) or array_key_exists(-1,$equalities)){
			$value = Record::apply($this->evaluate($equalities[$key] ?? $equalities[-1]),'NUMERIC');
			if(is_int($value)){
				$payload = $this->tree->find($table['root'],$value);
				if(is_null($payload) === false){
					yield $value => $this->row($table,$value,$payload);
				}
			}
			return;
		}
		$best = null;
		foreach($table['indexes'] as $index){
			$matched = 0;
			foreach($index['columns'] as $column){
				if(array_key_exists($column,$equalities) === false){
					break;
				}
				$matched++;
			}
			if($matched > 0 and (is_null($best) or $matched > $best[1] or ($matched === $best[1] and $index['unique'] and $best[0]['unique'] === false))){
				$best = array($index,$matched);
			}
		}
		if(is_null($best) === false){
			$prefix = array();
			foreach(array_slice($best[0]['columns'],0,$best[1]) as $column){
				$value = Record::apply($this->evaluate($equalities[$column]),$table['columns'][$column]['affinity']);
				if(is_null($value)){
					return;
				}
				$prefix []= $value;
			}
			$rowids = array();
			foreach($this->tree->range($best[0]['root'],$prefix) as $entry){
				if(Record::order($entry,$prefix) !== 0){
					break;
				}
				$rowids []= $entry[count($entry) - 1];
				$this->tick();
			}
			foreach($rowids as $rowid){
				$payload = is_int($rowid) ? $this->tree->find($table['root'],$rowid) : null;
				if(is_null($payload)){
					throw new QueryError('database disk image is malformed',11);
				}
				yield $rowid => $this->row($table,$rowid,$payload);
			}
			return;
		}
		foreach($this->tree->scan($table['root']) as $rowid => $payload){
			yield $rowid => $this->row($table,$rowid,$payload);
			$this->tick();
		}
	}
	private static function affinity(array $node) : string {
		return match($node[0]){
			'field' => $node[3],
			'cast' => Record::affinity($node[2]),
			'collate' => self::affinity($node[1]),
			default => strval(null)
		};
	}
	private function field(string $alias,array $table,string $name) : ? array {
		if(array_key_exists($name,$table['names'])){
			$index = $table['names'][$name];
			return array('field',$alias,$index,$index === $table['rowid'] ? 'INTEGER' : $table['columns'][$index]['affinity']);
		} else if(in_array($name,self::ROWIDS,true)){
			return array('field',$alias,$table['rowid'] ?? -1,'INTEGER');
		}
		return null;
	}
	private function resolve(array $node,array $sources,bool $aggregate = false) : array {
		switch($node[0]){
			case 'literal':
			case 'parameter':
			case 'field':
			case 'aggregate':
				return $node;
			case 'column':
				$name = strtolower($node[2]);
				if(is_null($node[1]) === false){
					$alias = strtolower($node[1]);
					$field = array_key_exists($alias,$sources) ? $this->field($alias,$sources[$alias],$name) : null;
					return $field ?? throw new QueryError('no such column: '.$node[1].chr(46).$node[2],1);
				}
				$found = null;
				foreach($sources as $alias => $table){
					$field = $this->field($alias,$table,$name);
					if(is_null($field) === false){
						if(is_null($found) === false){
							if($alias === 'excluded'){
								continue;
							}
							throw new QueryError('ambiguous column name: '.$node[2],1);
						}
						$found = $field;
					}
				}
				if(is_null($found) and array_key_exists($name,$this->outputs)){
					return $this->outputs[$name];
				} else if(is_null($found) and $node[3]){
					return array('literal',$node[2]);
				}
				return $found ?? throw new QueryError('no such column: '.$node[2],1);
			case 'unary':
			case 'binary':
			case 'logic':
				$node[2] = $this->resolve($node[2],$sources,$aggregate);
				if(isset($node[3])){
					$node[3] = $this->resolve($node[3],$sources,$aggregate);
				}
				return $node;
			case 'not':
			case 'isnull':
			case 'cast':
				$node[1] = $this->resolve($node[1],$sources,$aggregate);
				return $node;
			case 'collate':
				if($node[2] !== 'BINARY'){
					throw new UnsupportedError('The collation '.$node[2].' is not supported by the native SQLite driver');
				}
				return $this->resolve($node[1],$sources,$aggregate);
			case 'is':
				$node[1] = $this->resolve($node[1],$sources,$aggregate);
				$node[2] = $this->resolve($node[2],$sources,$aggregate);
				return $node;
			case 'in':
				$node[1] = $this->resolve($node[1],$sources,$aggregate);
				$node[2] = array_map(fn(array $item) : array => $this->resolve($item,$sources,$aggregate),$node[2]);
				return $node;
			case 'between':
			case 'like':
				foreach(array(1,2,3) as $position){
					$node[$position] = is_null($node[$position]) ? null : $this->resolve($node[$position],$sources,$aggregate);
				}
				return $node;
			case 'case':
				$node[1] = is_null($node[1]) ? null : $this->resolve($node[1],$sources,$aggregate);
				$node[2] = array_map(fn(array $branch) : array => array($this->resolve($branch[0],$sources,$aggregate),$this->resolve($branch[1],$sources,$aggregate)),$node[2]);
				$node[3] = is_null($node[3]) ? null : $this->resolve($node[3],$sources,$aggregate);
				return $node;
			case 'call':
				$grouped = (in_array($node[1],Expression::AGGREGATES,true) and ($node[4] or count($node[2]) === 1 or in_array($node[1],array('group_concat','string_agg'),true)));
				if($grouped){
					if($aggregate === false){
						throw new QueryError('misuse of aggregate function '.$node[1].'()',1);
					}
					$this->aggregates []= array($node[1],array_map(fn(array $item) : array => $this->resolve($item,$sources,false),$node[2]),$node[3],$node[4]);
					return array('aggregate',count($this->aggregates) - 1);
				}
				$node[2] = array_map(fn(array $item) : array => $this->resolve($item,$sources,$aggregate),$node[2]);
				return $node;
			default:
				throw new \LogicException('Unknown expression node '.$node[0]);
		}
	}
	private function relate(array $left,array $right,array $rows) : ? int {
		$a = $this->evaluate($left,$rows);
		$b = $this->evaluate($right,$rows);
		if(is_null($a) or is_null($b)){
			return null;
		}
		list($a,$b) = Expression::coerce($a,self::affinity($left),$b,self::affinity($right));
		return Record::compare($a,$b);
	}
	private function evaluate(array $node,array $rows = array()) : mixed {
		switch($node[0]){
			case 'literal':
				return $node[1];
			case 'field':
				return $rows[$node[1]][$node[2]] ?? null;
			case 'parameter':
				if(array_key_exists($node[1],$this->parameters) === false){
					throw new QueryError('Incorrect number of bindings supplied',25);
				}
				return $this->parameters[$node[1]];
			case 'binary':
				switch($node[1]){
					case chr(61):
						$order = $this->relate($node[2],$node[3],$rows);
						return is_null($order) ? null : intval($order === 0);
					case '!=':
						$order = $this->relate($node[2],$node[3],$rows);
						return is_null($order) ? null : intval($order !== 0);
					case chr(60):
						$order = $this->relate($node[2],$node[3],$rows);
						return is_null($order) ? null : intval($order < 0);
					case '<=':
						$order = $this->relate($node[2],$node[3],$rows);
						return is_null($order) ? null : intval($order <= 0);
					case chr(62):
						$order = $this->relate($node[2],$node[3],$rows);
						return is_null($order) ? null : intval($order > 0);
					case '>=':
						$order = $this->relate($node[2],$node[3],$rows);
						return is_null($order) ? null : intval($order >= 0);
					default:
						return Expression::arithmetic($node[1],$this->evaluate($node[2],$rows),$this->evaluate($node[3],$rows));
				}
			case 'logic':
				$left = Expression::truth($this->evaluate($node[2],$rows));
				if($node[1] === 'AND'){
					if($left === false){
						return 0;
					}
					$right = Expression::truth($this->evaluate($node[3],$rows));
					return $right === false ? 0 : ((is_null($left) or is_null($right)) ? null : 1);
				} else {
					if($left === true){
						return 1;
					}
					$right = Expression::truth($this->evaluate($node[3],$rows));
					return $right === true ? 1 : ((is_null($left) or is_null($right)) ? null : 0);
				}
			case 'not':
				$value = Expression::truth($this->evaluate($node[1],$rows));
				return is_null($value) ? null : intval($value === false);
			case 'isnull':
				return intval(is_null($this->evaluate($node[1],$rows)) !== $node[2]);
			case 'is':
				$a = $this->evaluate($node[1],$rows);
				$b = $this->evaluate($node[2],$rows);
				if(is_null($a) or is_null($b)){
					$same = (is_null($a) and is_null($b));
				} else {
					list($a,$b) = Expression::coerce($a,self::affinity($node[1]),$b,self::affinity($node[2]));
					$same = Record::compare($a,$b) === 0;
				}
				return intval($same !== $node[3]);
			case 'unary':
				$value = $this->evaluate($node[2],$rows);
				if(is_null($value)){
					return null;
				} else if($node[1] === chr(43)){
					return $value;
				} else if($node[1] === chr(126)){
					return ~ Expression::integer($value);
				}
				$number = Expression::number($value);
				return $number === PHP_INT_MIN ? - floatval($number) : - $number;
			case 'in':
				$value = $this->evaluate($node[1],$rows);
				if(is_null($value)){
					return empty($node[2]) ? intval($node[3]) : null;
				}
				$affinity = self::affinity($node[1]);
				$unknown = false;
				foreach($node[2] as $item){
					$candidate = $this->evaluate($item,$rows);
					if(is_null($candidate)){
						$unknown = true;
						continue;
					}
					list($a,$b) = Expression::coerce($value,$affinity,$candidate,strval(null));
					if(Record::compare($a,$b) === 0){
						return intval($node[3] === false);
					}
				}
				return $unknown ? null : intval($node[3]);
			case 'between':
				$low = $this->relate($node[1],$node[2],$rows);
				$high = $this->relate($node[1],$node[3],$rows);
				if($low === -1 or $high === 1){
					return intval($node[4]);
				}
				return (is_null($low) or is_null($high)) ? null : intval($node[4] === false);
			case 'like':
				$subject = $this->evaluate($node[1],$rows);
				$pattern = $this->evaluate($node[2],$rows);
				if(is_null($subject) or is_null($pattern)){
					return null;
				}
				$escape = is_null($node[3]) ? null : Expression::string($this->evaluate($node[3],$rows));
				return intval(Expression::like($node[5],strval(Expression::string($pattern)),strval(Expression::string($subject)),$escape) !== $node[4]);
			case 'case':
				foreach($node[2] as list($condition,$result)){
					if(is_null($node[1])){
						$matched = Expression::truth($this->evaluate($condition,$rows)) === true;
					} else {
						$matched = $this->relate($node[1],$condition,$rows) === 0;
					}
					if($matched){
						return $this->evaluate($result,$rows);
					}
				}
				return is_null($node[3]) ? null : $this->evaluate($node[3],$rows);
			case 'cast':
				return Expression::cast($this->evaluate($node[1],$rows),$node[2]);
			case 'aggregate':
				return $this->finish($node[1]);
			case 'call':
				$arguments = array();
				foreach($node[2] as $argument){
					$arguments []= $this->evaluate($argument,$rows);
				}
				return match($node[1]){
					'last_insert_rowid' => $this->insertId,
					'changes' => $this->changes,
					'total_changes' => $this->total,
					default => Expression::call($node[1],$arguments)
				};
			default:
				throw new \LogicException('Unknown expression node '.$node[0]);
		}
	}
	private function step(array & $state,array $aggregate,array $rows) : void {
		list($name,$arguments,$distinct,$star) = $aggregate;
		if($star or empty($arguments)){
			$state['count'] = ($state['count'] ?? 0) + 1;
			return;
		}
		$value = $this->evaluate($arguments[0],$rows);
		if(is_null($value)){
			return;
		}
		if($distinct){
			$key = Expression::key($value);
			if(isset($state['seen'][$key])){
				return;
			}
			$state['seen'][$key] = true;
		}
		$state['count'] = ($state['count'] ?? 0) + 1;
		switch($name){
			case 'sum':
			case 'total':
			case 'avg':
				$state['sum'] = ($state['sum'] ?? 0) + Expression::number($value);
				break;
			case 'min':
				if(array_key_exists('value',$state) === false or Record::compare($value,$state['value']) < 0){
					$state['value'] = $value;
				}
				break;
			case 'max':
				if(array_key_exists('value',$state) === false or Record::compare($value,$state['value']) > 0){
					$state['value'] = $value;
				}
				break;
			case 'group_concat':
			case 'string_agg':
				$state['list'] []= strval(Expression::string($value));
				$state['separator'] = isset($arguments[1]) ? strval(Expression::string($this->evaluate($arguments[1],$rows))) : chr(44);
				break;
		}
	}
	private function finish(int $position) : mixed {
		$state = $this->states[$position] ?? array();
		$count = $state['count'] ?? 0;
		return match($this->aggregates[$position][0]){
			'count' => $count,
			'sum' => $count > 0 ? $state['sum'] : null,
			'total' => floatval($state['sum'] ?? 0),
			'avg' => $count > 0 ? $state['sum'] / $count : null,
			'min' , 'max' => $state['value'] ?? null,
			default => $count > 0 ? implode($state['separator'],$state['list']) : null
		};
	}
	private function sources(array $from) : array {
		$sources = array();
		foreach($from as $source){
			$alias = strtolower($source['alias']);
			if(array_key_exists($alias,$sources)){
				throw new QueryError('ambiguous table name: '.$source['alias'],1);
			}
			$sources[$alias] = $this->table($source['table']);
		}
		return $sources;
	}
	private function combine(array $from,array $sources,? array $where) : \Generator {
		if(empty($from)){
			yield array();
			return;
		}
		$aliases = array_keys($sources);
		$plans = array();
		foreach($from as $level => $source){
			if($level === 0){
				continue;
			}
			$alias = $aliases[$level];
			$condition = is_null($source['on']) ? null : $this->resolve($source['on'],$sources);
			$plan = array('alias'=>$alias,'condition'=>$condition,'left'=>$source['join'] === 'left','rows'=>array(),'probe'=>null,'hash'=>array());
			$earlier = array_slice($aliases,0,$level);
			foreach(array_merge(self::conjuncts($condition),$plan['left'] ? array() : self::conjuncts($where)) as $node){
				if($node[0] === 'binary' and $node[1] === chr(61) and $node[2][0] === 'field' and $node[3][0] === 'field' and $node[2][3] === $node[3][3]){
					foreach(array(array($node[2],$node[3]),array($node[3],$node[2])) as list($inner,$outer)){
						if($inner[1] === $alias and in_array($outer[1],$earlier,true)){
							$plan['probe'] = array($inner,$outer);
							break 2;
						}
					}
				}
			}
			foreach($this->candidates($sources[$alias],$alias,$where) as $values){
				if(is_null($plan['probe'])){
					$plan['rows'] []= $values;
				} else if(is_null($values[$plan['probe'][0][2]] ?? null) === false){
					$plan['hash'][Expression::key($values[$plan['probe'][0][2]])] []= $values;
				}
			}
			$plans[$level] = $plan;
		}
		foreach($this->candidates($sources[$aliases[0]],$aliases[0],$where) as $values){
			yield from $this->nest($plans,1,array($aliases[0]=>$values));
		}
	}
	private function nest(array $plans,int $level,array $rows) : \Generator {
		if(array_key_exists($level,$plans) === false){
			yield $rows;
			return;
		}
		$plan = $plans[$level];
		$matched = false;
		if(is_null($plan['probe'])){
			$candidates = $plan['rows'];
		} else {
			$value = $this->evaluate($plan['probe'][1],$rows);
			$candidates = is_null($value) ? array() : ($plan['hash'][Expression::key($value)] ?? array());
		}
		foreach($candidates as $values){
			$rows[$plan['alias']] = $values;
			$this->tick();
			if(is_null($plan['condition']) or Expression::truth($this->evaluate($plan['condition'],$rows)) === true){
				$matched = true;
				yield from $this->nest($plans,$level + 1,$rows);
			}
		}
		if($matched === false and $plan['left']){
			$rows[$plan['alias']] = array();
			yield from $this->nest($plans,$level + 1,$rows);
		}
	}
	private function bound(? array $expression) : ? int {
		if(is_null($expression)){
			return null;
		}
		$value = Record::apply($this->evaluate($this->resolve($expression,array())),'NUMERIC');
		return is_int($value) ? $value : throw new QueryError('datatype mismatch',20);
	}
	private function select(array $statement,bool $raw = false) : \Generator {
		$sources = $this->sources($statement['from']);
		$this->aggregates = array();
		$outputs = array();
		$names = array();
		$aliases = array();
		foreach($statement['columns'] as $column){
			if($column['star'] === false){
				$output = $this->resolve($column['expression'],$sources,true);
				$outputs []= $output;
				$names []= $column['alias'] ?? match(true){
					$column['expression'][0] !== 'column' => $column['text'],
					$output[0] !== 'field' => $column['expression'][2],
					$output[2] < 0 => 'rowid',
					default => $sources[$output[1]]['columns'][$output[2]]['name']
				};
				$aliases []= $column['alias'];
				continue;
			}
			$matched = false;
			foreach($sources as $alias => $table){
				if($column['star'] === true or strtolower($column['star']) === $alias){
					$matched = true;
					foreach($table['columns'] as $index => $definition){
						$outputs []= array('field',$alias,$index,$definition['affinity']);
						$names []= $definition['name'];
						$aliases []= null;
					}
				}
			}
			if($matched === false){
				throw new QueryError($column['star'] === true ? 'no tables specified' : 'no such table: '.$column['star'],1);
			}
		}
		$term = function(array $expression,bool $aggregate) use($outputs,$aliases,$sources) : array {
			if($expression[0] === 'literal' and is_int($expression[1])){
				return $outputs[$expression[1] - 1] ?? throw new QueryError('ORDER BY or GROUP BY term out of range - should be between 1 and '.count($outputs),1);
			} else if($expression[0] === 'column' and is_null($expression[1])){
				foreach($aliases as $position => $alias){
					if(is_null($alias) === false and strcasecmp($alias,$expression[2]) === 0){
						return $outputs[$position];
					}
				}
			}
			return $this->resolve($expression,$sources,$aggregate);
		};
		foreach($aliases as $position => $alias){
			if(is_null($alias) === false){
				$this->outputs[strtolower($alias)] ??= $outputs[$position];
			}
		}
		try {
			$where = is_null($statement['where']) ? null : $this->resolve($statement['where'],$sources);
			$group = array_map(static fn(array $expression) : array => $term($expression,false),$statement['group']);
			$having = is_null($statement['having']) ? null : $this->resolve($statement['having'],$sources,true);
			$order = array_map(static fn(array $item) : array => array($term($item[0],true),$item[1],$item[2]),$statement['order']);
		} finally {
			$this->outputs = array();
		}
		$limit = $this->bound($statement['limit']);
		$offset = max(0,$this->bound($statement['offset']) ?? 0);
		$limit = (is_null($limit) or $limit < 0) ? PHP_INT_MAX : $limit;
		$aggregates = $this->aggregates;
		$grouped = (empty($aggregates) === false or empty($group) === false or is_null($having) === false);
		$emit = static fn(array $values) : array => $raw ? $values : array_combine($names,array_map(Expression::output(...),$values));
		if($raw === false){
			yield 'columns' => $names;
		}
		$stream = (function() use($statement,$sources,$where) : \Generator {
			foreach($this->combine($statement['from'],$sources,$where) as $rows){
				if(is_null($where) or Expression::truth($this->evaluate($where,$rows)) === true){
					yield $rows;
				}
			}
		})();
		if($grouped === false and empty($order) and $statement['distinct'] === false){
			foreach($stream as $rows){
				if($limit <= 0){
					break;
				} else if($offset > 0){
					$offset--;
					continue;
				}
				$values = array();
				foreach($outputs as $output){
					$values []= $this->evaluate($output,$rows);
				}
				$limit--;
				yield 'row' => $emit($values);
			}
			if($raw === false){
				yield 'result' => array(0,null,null);
			}
			return;
		}
		$results = array();
		$project = function(array $rows) use($outputs,$order) : array {
			$values = array();
			foreach($outputs as $output){
				$values []= $this->evaluate($output,$rows);
			}
			$keys = array();
			foreach($order as $item){
				$keys []= $this->evaluate($item[0],$rows);
			}
			return array($values,$keys);
		};
		if($grouped){
			$groups = array();
			foreach($stream as $rows){
				$key = serialize(array_map(fn(array $expression) : string => Expression::key($this->evaluate($expression,$rows)),$group));
				if(array_key_exists($key,$groups) === false){
					$groups[$key] = array('states'=>array_fill(0,count($aggregates),array()));
				}
				$groups[$key]['rows'] = $rows;
				foreach($aggregates as $position => $aggregate){
					$this->step($groups[$key]['states'][$position],$aggregate,$rows);
				}
			}
			if(empty($groups) and empty($group)){
				$groups []= array('states'=>array_fill(0,count($aggregates),array()),'rows'=>array());
			}
			$this->aggregates = $aggregates;
			foreach($groups as $entry){
				$this->states = $entry['states'];
				if(is_null($having) or Expression::truth($this->evaluate($having,$entry['rows'])) === true){
					$results []= $project($entry['rows']);
				}
			}
			$this->states = array();
		} else {
			foreach($stream as $rows){
				$results []= $project($rows);
			}
		}
		if($statement['distinct']){
			$seen = array();
			$results = array_values(array_filter($results,static function(array $result) use(&$seen) : bool {
				$key = serialize(array_map(Expression::key(...),$result[0]));
				return array_key_exists($key,$seen) ? false : ($seen[$key] = true);
			}));
		}
		if(empty($order) === false){
			usort($results,static function(array $a,array $b) use($order) : int {
				foreach($order as $position => list(,$descending,$nulls)){
					$left = $a[1][$position];
					$right = $b[1][$position];
					if(is_null($nulls) === false and is_null($left) !== is_null($right)){
						return (is_null($left) === ($nulls === 'first')) ? -1 : 1;
					}
					$result = Record::compare($left,$right);
					if($result !== 0){
						return $descending ? - $result : $result;
					}
				}
				return 0;
			});
		}
		foreach(array_slice($results,$offset,$limit === PHP_INT_MAX ? null : $limit) as $result){
			yield 'row' => $emit($result[0]);
		}
		if($raw === false){
			yield 'result' => array(0,null,null);
		}
	}
	private function conform(array $table,array $values,string $policy) : ? array {
		foreach($table['columns'] as $index => $column){
			$value = Record::apply($values[$index] ?? null,$column['affinity']);
			if(is_float($value) and is_nan($value)){
				$value = null;
			}
			if(is_null($value) and $column['notnull'] and $index !== $table['rowid']){
				if($policy === 'IGNORE'){
					return null;
				} else if($policy === 'REPLACE' and is_null($column['value']) === false){
					$value = $column['value'];
				} else {
					throw new QueryError('NOT NULL constraint failed: '.$table['name'].chr(46).$column['name'],19);
				}
			}
			$values[$index] = $value;
		}
		foreach($table['checks'] as $check){
			if(Expression::truth($this->evaluate($check,array(strtolower($table['name'])=>$values))) === false){
				if($policy === 'IGNORE'){
					return null;
				}
				throw new QueryError('CHECK constraint failed: '.$table['name'],19);
			}
		}
		return $values;
	}
	private static function key(array $index,array $values,? int $rowid = null) : array {
		$key = array();
		foreach($index['columns'] as $column){
			$key []= $values[$column];
		}
		if(is_null($rowid) === false){
			$key []= $rowid;
		}
		return $key;
	}
	private function conflicts(array $table,array $values,? int $rowid,? int $ignore) : array {
		$found = array();
		if(is_null($rowid) === false and $rowid !== $ignore and is_null($this->tree->find($table['root'],$rowid)) === false){
			$found []= array('rowid',$rowid);
		}
		foreach($table['indexes'] as $position => $index){
			if($index['unique'] === false){
				continue;
			}
			$key = self::key($index,$values);
			if(in_array(null,$key,true)){
				continue;
			}
			foreach($this->tree->range($index['root'],$key) as $entry){
				if(Record::order($entry,$key) === 0 and $entry[count($entry) - 1] !== $ignore){
					$found []= array($position,$entry[count($entry) - 1]);
				}
				break;
			}
		}
		return $found;
	}
	private function violation(array $table,array $conflict) : QueryError {
		if($conflict[0] === 'rowid'){
			$columns = array(is_null($table['rowid']) ? 'rowid' : $table['columns'][$table['rowid']]['name']);
		} else {
			$columns = array_map(static fn(int $column) : string => $table['columns'][$column]['name'],$table['indexes'][$conflict[0]]['columns']);
		}
		return new QueryError('UNIQUE constraint failed: '.implode(', ',array_map(static fn(string $column) : string => $table['name'].chr(46).$column,$columns)),19);
	}
	private function write(array $table,int $rowid,array $values) : void {
		$compact = $this->compact();
		$record = array();
		foreach($table['columns'] as $index => $column){
			$record []= $index === $table['rowid'] ? null : $values[$index];
		}
		$this->tree->insert($table['root'],$rowid,Record::encode($record,$compact));
		foreach($table['indexes'] as $index){
			$key = self::key($index,$values,$rowid);
			$this->tree->add($index['root'],$key,Record::encode($key,$compact));
		}
	}
	private function erase(array $table,int $rowid,? array $values = null) : void {
		if(is_null($values)){
			$payload = $this->tree->find($table['root'],$rowid);
			if(is_null($payload)){
				return;
			}
			$values = $this->row($table,$rowid,$payload);
		}
		foreach($table['indexes'] as $index){
			if($this->tree->drop($index['root'],self::key($index,$values,$rowid)) === false){
				throw new QueryError('database disk image is malformed',11);
			}
		}
		$this->tree->remove($table['root'],$rowid);
	}
	private function identity(array $table,array $values,? int $fallback) : ? int {
		$given = is_null($table['rowid']) ? ($values[-1] ?? $fallback) : $values[$table['rowid']];
		if(is_null($given)){
			return null;
		}
		$given = Record::apply($given,'INTEGER');
		return is_int($given) ? $given : throw new QueryError('datatype mismatch',20);
	}
	private function sequence(array $table,? int $value = null) : int {
		$sequence = $this->schema['tables']['sqlite_sequence'] ?? null;
		if(is_null($sequence)){
			return 0;
		}
		foreach($this->tree->scan($sequence['root']) as $rowid => $payload){
			$row = Record::decode($payload);
			if(($row[0] ?? null) === $table['name']){
				if(is_null($value) === false and $value > intval($row[1] ?? 0)){
					$this->tree->insert($sequence['root'],$rowid,Record::encode(array($table['name'],$value),$this->compact()));
				}
				return intval($row[1] ?? 0);
			}
		}
		if(is_null($value) === false){
			$this->tree->insert($sequence['root'],($this->tree->maximum($sequence['root']) ?? 0) + 1,Record::encode(array($table['name'],$value),$this->compact()));
		}
		return 0;
	}
	private function modify(array $table,int $rowid,array $old,array $new,string $policy) : bool {
		$new = $this->conform($table,$new,$policy);
		if(is_null($new)){
			return false;
		}
		$target = $this->identity($table,$new,$rowid) ?? throw new QueryError('datatype mismatch',20);
		$new[-1] = $target;
		$found = $this->conflicts($table,$new,$target === $rowid ? null : $target,$rowid);
		if(empty($found) === false){
			if($policy === 'IGNORE'){
				return false;
			} else if($policy !== 'REPLACE'){
				throw $this->violation($table,$found[0]);
			}
			foreach($found as $conflict){
				$this->erase($table,$conflict[1]);
			}
		}
		$compact = $this->compact();
		foreach($table['indexes'] as $index){
			$before = self::key($index,$old,$rowid);
			$after = self::key($index,$new,$target);
			if(serialize($before) !== serialize($after)){
				if($this->tree->drop($index['root'],$before) === false){
					throw new QueryError('database disk image is malformed',11);
				}
				$this->tree->add($index['root'],$after,Record::encode($after,$compact));
			}
		}
		if($target !== $rowid){
			$this->tree->remove($table['root'],$rowid);
		}
		$record = array();
		foreach($table['columns'] as $index => $column){
			$record []= $index === $table['rowid'] ? null : $new[$index];
		}
		$this->tree->insert($table['root'],$target,Record::encode($record,$compact));
		if($table['autoincrement'] and $target !== $rowid){
			$this->sequence($table,$target);
		}
		return true;
	}
	private function insert(array $statement) : \Generator {
		$table = $this->writable($statement['table']);
		$alias = strtolower($table['name']);
		$targets = array();
		if(is_null($statement['columns'])){
			$targets = array_keys($table['columns']);
		} else {
			foreach($statement['columns'] as $name){
				$key = strtolower($name);
				if(array_key_exists($key,$table['names'])){
					$targets []= $table['names'][$key];
				} else if(in_array($key,self::ROWIDS,true)){
					$targets []= -1;
				} else {
					throw new QueryError('table '.$table['name'].' has no column named '.$name,1);
				}
			}
		}
		if(is_null($statement['select'])){
			$rows = array();
			foreach($statement['rows'] as $row){
				if(count($row) !== count($targets) and $statement['columns'] !== array()){
					throw new QueryError(is_null($statement['columns']) ? 'table '.$table['name'].' has '.count($targets).' columns but '.count($row).' values were supplied' : count($row).' values for '.count($targets).' columns',1);
				}
				$rows []= array_map(fn(array $expression) : array => $this->resolve($expression,array()),$row);
			}
		} else {
			$rows = array();
			foreach($this->select($statement['select'],true) as $values){
				if(count($values) !== count($targets)){
					throw new QueryError('table '.$table['name'].' has '.count($targets).' columns but '.count($values).' values were supplied',1);
				}
				$rows []= array_map(static fn(mixed $value) : array => array('literal',$value),$values);
			}
		}
		$sources = array($alias=>$table,'excluded'=>$table);
		$upserts = array();
		foreach($statement['upsert'] as $clause){
			$constraint = null;
			if(is_null($clause['target']) === false){
				$columns = array_map(fn(string $name) : int => $table['names'][strtolower($name)] ?? (in_array(strtolower($name),self::ROWIDS,true) ? -1 : throw new QueryError('no such column: '.$name,1)),$clause['target']);
				if($columns === array($table['rowid'] ?? -1) or $columns === array(-1)){
					$constraint = 'rowid';
				}
				foreach($table['indexes'] as $position => $index){
					$sorted = $index['columns'];
					sort($sorted);
					sort($columns);
					if($index['unique'] and $sorted === $columns){
						$constraint ??= $position;
					}
				}
				if(is_null($constraint)){
					throw new QueryError('ON CONFLICT clause does not match any PRIMARY KEY or UNIQUE constraint',1);
				}
			} else if($clause['action'] === 'update' and $clause !== $statement['upsert'][count($statement['upsert']) - 1]){
				throw new QueryError('ON CONFLICT DO UPDATE without a conflict target is only allowed in the last clause',1);
			}
			$set = array();
			foreach($clause['set'] as list($name,$expression)){
				$set []= array($table['names'][strtolower($name)] ?? throw new QueryError('no such column: '.$name,1),$this->resolve($expression,$sources));
			}
			$upserts []= array($constraint,$clause['action'],$set,is_null($clause['where']) ? null : $this->resolve($clause['where'],$sources));
		}
		$changes = 0;
		foreach($rows as $row){
			$values = array();
			foreach($table['columns'] as $index => $column){
				$values[$index] = is_null($column['default']) ? null : $this->evaluate($this->resolve($column['default'],array()));
			}
			foreach($targets as $position => $target){
				$values[$target] = $this->evaluate($row[$position]);
			}
			if($this->place($table,$values,$statement['conflict'],$upserts)){
				$changes++;
			}
			$this->tick();
		}
		$this->changes = $changes;
		$this->total += $changes;
		yield 'result' => array($changes,$this->insertId,null);
	}
	private function place(array $table,array $values,string $policy,array $upserts) : bool {
		$alias = strtolower($table['name']);
		$values = $this->conform($table,$values,$policy);
		if(is_null($values)){
			return false;
		}
		$given = $this->identity($table,$values,null);
		$rowid = $given;
		if(is_null($rowid)){
			$maximum = $this->tree->maximum($table['root']) ?? 0;
			if($table['autoincrement']){
				$maximum = max($maximum,$this->sequence($table));
			}
			if($maximum === PHP_INT_MAX){
				throw new QueryError('database or disk is full',13);
			}
			$rowid = $maximum + 1;
		}
		if(is_null($table['rowid']) === false){
			$values[$table['rowid']] = $rowid;
		}
		$values[-1] = $rowid;
		$found = $this->conflicts($table,$values,$given,null);
		if(empty($found) === false){
			foreach($upserts as list($constraint,$action,$set,$where)){
				foreach($found as $conflict){
					if(is_null($constraint) or $constraint === $conflict[0]){
						if($action === 'nothing'){
							return false;
						}
						$old = $this->row($table,$conflict[1],strval($this->tree->find($table['root'],$conflict[1])));
						$rows = array($alias=>$old,'excluded'=>$values);
						if(is_null($where) === false and Expression::truth($this->evaluate($where,$rows)) !== true){
							return false;
						}
						$new = $old;
						foreach($set as list($index,$expression)){
							$new[$index] = $this->evaluate($expression,$rows);
						}
						return $this->modify($table,$conflict[1],$old,$new,'ABORT');
					}
				}
			}
			if($policy === 'IGNORE'){
				return false;
			} else if($policy !== 'REPLACE'){
				throw $this->violation($table,$found[0]);
			}
			foreach($found as $conflict){
				$this->erase($table,$conflict[1]);
			}
		}
		$this->write($table,$rowid,$values);
		if($table['autoincrement']){
			$this->sequence($table,$rowid);
		}
		$this->insertId = $rowid;
		return true;
	}
	private function matches(array $table,string $alias,? array $where) : array {
		$matches = array();
		foreach($this->candidates($table,$alias,$where) as $values){
			if(is_null($where) or Expression::truth($this->evaluate($where,array($alias=>$values))) === true){
				$matches []= $values;
			}
		}
		return $matches;
	}
	private function update(array $statement) : \Generator {
		$table = $this->writable($statement['table']);
		$alias = strtolower($table['name']);
		$sources = array($alias=>$table);
		$set = array();
		foreach($statement['set'] as list($name,$expression)){
			$set []= array($table['names'][strtolower($name)] ?? throw new QueryError('no such column: '.$name,1),$this->resolve($expression,$sources));
		}
		$where = is_null($statement['where']) ? null : $this->resolve($statement['where'],$sources);
		$changes = 0;
		foreach($this->matches($table,$alias,$where) as $old){
			$rowid = $old[-1];
			if($statement['conflict'] === 'REPLACE'){
				$payload = $this->tree->find($table['root'],$rowid);
				if(is_null($payload)){
					continue;
				}
				$old = $this->row($table,$rowid,$payload);
			}
			$new = $old;
			foreach($set as list($index,$expression)){
				$new[$index] = $this->evaluate($expression,array($alias=>$old));
			}
			if($this->modify($table,$rowid,$old,$new,$statement['conflict'])){
				$changes++;
			}
			$this->tick();
		}
		$this->changes = $changes;
		$this->total += $changes;
		yield 'result' => array($changes,null,null);
	}
	private function delete(array $statement) : \Generator {
		$table = $this->writable($statement['table']);
		$alias = strtolower($table['name']);
		$where = is_null($statement['where']) ? null : $this->resolve($statement['where'],array($alias=>$table));
		$changes = 0;
		if(is_null($where)){
			foreach($this->tree->scan($table['root']) as $payload){
				$changes++;
			}
			$this->tree->clear($table['root'],false);
			foreach($table['indexes'] as $index){
				$this->tree->clear($index['root'],false);
			}
		} else {
			foreach($this->matches($table,$alias,$where) as $values){
				$this->erase($table,$values[-1],$values);
				$changes++;
				$this->tick();
			}
		}
		$this->changes = $changes;
		$this->total += $changes;
		yield 'result' => array($changes,null,null);
	}
	private function taken(string $name) : bool {
		$key = strtolower($name);
		return (array_key_exists($key,$this->schema['tables']) or array_key_exists($key,$this->schema['indexes']) or array_key_exists($key,$this->schema['views']));
	}
	private function createTable(array $statement) : \Generator {
		$name = $statement['name'];
		if($this->taken($name) or in_array(strtolower($name),array('sqlite_schema','sqlite_temp_master'),true)){
			if($statement['exists'] and array_key_exists(strtolower($name),$this->schema['tables'])){
				yield 'result' => array(0,null,null);
				return;
			}
			throw new QueryError((array_key_exists(strtolower($name),$this->schema['indexes']) ? 'there is already an index named ' : 'table ').$name.(array_key_exists(strtolower($name),$this->schema['indexes']) ? strval(null) : ' already exists'),1);
		} else if(str_starts_with(strtolower($name),'sqlite_')){
			throw new QueryError('object name reserved for internal use: '.$name,1);
		}
		$table = $this->define($statement,0,0);
		if(is_null($table['broken']) === false or is_null($table['locked']) === false){
			throw new UnsupportedError(strval($table['broken'] ?? $table['locked']));
		}
		foreach($table['expected'] as $expected){
			if($expected['usable'] === false){
				throw new UnsupportedError('Descending or collated PRIMARY KEY and UNIQUE constraints are not supported by the native SQLite driver');
			}
		}
		$this->register('table',$name,$name,$this->tree->create(true),$statement['sql']);
		foreach($table['expected'] as $position => $expected){
			$this->register('index','sqlite_autoindex_'.$name.chr(95).($position + 1),$name,$this->tree->create(false),null);
		}
		if($table['autoincrement'] and array_key_exists('sqlite_sequence',$this->schema['tables']) === false){
			$this->register('table','sqlite_sequence','sqlite_sequence',$this->tree->create(true),'CREATE TABLE sqlite_sequence(name,seq)');
		}
		$this->bump();
		yield 'result' => array(0,null,null);
	}
	private function createIndex(array $statement) : \Generator {
		$name = $statement['name'];
		if($this->taken($name)){
			if($statement['exists'] and array_key_exists(strtolower($name),$this->schema['indexes'])){
				yield 'result' => array(0,null,null);
				return;
			}
			throw new QueryError(array_key_exists(strtolower($name),$this->schema['indexes']) ? 'index '.$name.' already exists' : 'there is already a table named '.$name,1);
		} else if(str_starts_with(strtolower($name),'sqlite_')){
			throw new QueryError('object name reserved for internal use: '.$name,1);
		}
		$table = $this->writable($statement['table']);
		$index = array('columns'=>array(),'unique'=>$statement['unique']);
		foreach($statement['columns'] as list($column,$collation,$descending)){
			if(is_null($column) or $descending or (is_null($collation) === false and $collation !== 'BINARY') or $statement['partial']){
				throw new UnsupportedError('Expression , partial , collated and descending indexes are not supported by the native SQLite driver');
			}
			$index['columns'] []= $table['names'][strtolower($column)] ?? throw new QueryError('no such column: '.$column,1);
		}
		$root = $this->tree->create(false);
		$compact = $this->compact();
		foreach($this->tree->scan($table['root']) as $rowid => $payload){
			$values = $this->row($table,$rowid,$payload);
			$key = self::key($index,$values);
			if($index['unique'] and in_array(null,$key,true) === false){
				foreach($this->tree->range($root,$key) as $entry){
					if(Record::order($entry,$key) === 0){
						throw new QueryError('UNIQUE constraint failed: '.implode(', ',array_map(static fn(int $column) : string => $table['name'].chr(46).$table['columns'][$column]['name'],$index['columns'])),19);
					}
					break;
				}
			}
			$key []= $rowid;
			$this->tree->add($root,$key,Record::encode($key,$compact));
			$this->tick();
		}
		$this->register('index',$name,$table['name'],$root,$statement['sql']);
		$this->bump();
		yield 'result' => array(0,null,null);
	}
	private function forget(array $rowids) : void {
		foreach($rowids as $rowid){
			$this->tree->remove(1,$rowid);
		}
	}
	private function drop(array $statement) : \Generator {
		$name = $statement['name'];
		$key = strtolower($name);
		if($statement['what'] === 'table'){
			if(array_key_exists($key,$this->schema['tables']) === false){
				if($statement['exists']){
					yield 'result' => array(0,null,null);
					return;
				}
				throw new QueryError('no such table: '.$name,1);
			}
			$table = $this->schema['tables'][$key];
			if(str_starts_with($key,'sqlite_')){
				throw new QueryError('table '.$name.' may not be dropped',1);
			}
			$rowids = array();
			$roots = array($table['root']);
			foreach($this->tree->scan(1) as $rowid => $payload){
				$row = array_pad(Record::decode($payload),5,null);
				if(strtolower(strval($row[2])) === $key){
					$rowids []= $rowid;
					if($row[0] === 'index'){
						$roots []= intval($row[3]);
					}
				}
			}
			foreach(array_unique($roots) as $root){
				$this->tree->clear($root,true);
			}
			$this->forget($rowids);
			$sequence = $this->schema['tables']['sqlite_sequence'] ?? null;
			if(is_null($sequence) === false){
				foreach($this->tree->scan($sequence['root']) as $rowid => $payload){
					if((Record::decode($payload)[0] ?? null) === $table['name']){
						$this->tree->remove($sequence['root'],$rowid);
						break;
					}
				}
			}
		} else {
			if(array_key_exists($key,$this->schema['indexes']) === false){
				if($statement['exists']){
					yield 'result' => array(0,null,null);
					return;
				}
				throw new QueryError('no such index: '.$name,1);
			}
			list(,$index,$automatic) = $this->schema['indexes'][$key];
			if($automatic){
				throw new QueryError('index associated with UNIQUE or PRIMARY KEY constraint cannot be dropped',1);
			}
			$this->tree->clear($index['root'],true);
			$this->forget(array($index['master']));
		}
		$this->bump();
		yield 'result' => array(0,null,null);
	}
	private function alter(array $statement) : \Generator {
		$table = $this->table($statement['table']);
		$column = $statement['column'];
		if($table['root'] === 1 or is_null($table['sql'])){
			throw new QueryError('table '.$statement['table'].' may not be altered',1);
		} else if(array_key_exists(strtolower($column['name']),$table['names'])){
			throw new QueryError('duplicate column name: '.$column['name'],1);
		} else if($column['primary']){
			throw new QueryError('Cannot add a PRIMARY KEY column',1);
		} else if($statement['unique']){
			throw new QueryError('Cannot add a UNIQUE column',1);
		} else if($column['generated'] or empty($column['checks']) === false or $column['collation'] !== 'BINARY'){
			throw new UnsupportedError('Adding generated , checked or collated columns is not supported by the native SQLite driver');
		}
		$value = null;
		if(is_null($column['default']) === false){
			if($column['default'][0] !== 'literal'){
				throw new QueryError('Cannot add a column with non-constant default',1);
			}
			$value = $column['default'][1];
		}
		if($column['notnull'] and is_null($value)){
			throw new QueryError('Cannot add a NOT NULL column with default value NULL',1);
		}
		$sql = substr($table['sql'],0,$table['close']).', '.$statement['text'].substr($table['sql'],$table['close']);
		$this->tree->insert(1,$table['master'],Record::encode(array('table',$table['name'],$table['name'],$table['root'],$sql),$this->compact()));
		if($this->pager->field(44) < 3){
			$this->pager->store(44,3);
		}
		$this->bump();
		yield 'result' => array(0,null,null);
	}
	private function pragma(array $statement) : \Generator {
		$value = $statement['value'];
		$rows = array();
		$columns = array($statement['name']);
		switch($statement['name']){
			case 'table_info':
			case 'table_xinfo':
				$columns = array('cid','name','type','notnull','dflt_value','pk');
				$table = $this->schema['tables'][strtolower(strval($value))] ?? null;
				foreach(is_null($table) ? array() : $table['columns'] as $index => $column){
					$rows []= array($index,$column['name'],$column['type'],intval($column['notnull']),$column['text'],$column['pk']);
				}
				break;
			case 'index_list':
				$columns = array('seq','name','unique','origin','partial');
				$table = $this->schema['tables'][strtolower(strval($value))] ?? null;
				foreach(is_null($table) ? array() : array_reverse($table['indexes']) as $position => $index){
					$rows []= array($position,$index['name'],intval($index['unique']),$index['origin'],0);
				}
				break;
			case 'index_info':
				$columns = array('seqno','cid','name');
				$entry = $this->schema['indexes'][strtolower(strval($value))] ?? null;
				foreach(is_null($entry) ? array() : $entry[1]['columns'] as $position => $column){
					$rows []= array($position,$column,$this->schema['tables'][$entry[0]]['columns'][$column]['name']);
				}
				break;
			case 'user_version':
			case 'application_id':
				$offset = $statement['name'] === 'user_version' ? 60 : 68;
				if(is_null($value)){
					$number = $this->pager->field($offset);
					$rows []= array($number < 0x80000000 ? $number : $number - 0x100000000);
				} else {
					$this->pager->store($offset,intval($value) & 0xffffffff);
					$columns = array();
				}
				break;
			case 'schema_version':
				$rows []= array($this->pager->field(40));
				break;
			case 'page_size':
				$rows []= array($this->pager->pageSize);
				break;
			case 'page_count':
				$rows []= array($this->pager->count);
				break;
			case 'freelist_count':
				$rows []= array($this->pager->field(36));
				break;
			case 'encoding':
				$rows []= array('UTF-8');
				break;
			case 'journal_mode':
				$rows []= array($this->pager->isMemory() ? 'memory' : 'delete');
				break;
			case 'synchronous':
				if(is_null($value)){
					$rows []= array($this->pager->synchronous ? 2 : 0);
				} else {
					$this->pager->synchronous = in_array(strtolower(strval($value)),array('0','off','false','no'),true) === false;
					$columns = array();
				}
				break;
			case 'busy_timeout':
				if(is_null($value) === false){
					$this->pager->busy = max(0,intval($value)) / 1000;
				}
				$columns = array('timeout');
				$rows []= array(intval($this->pager->busy * 1000));
				break;
			case 'foreign_keys':
				if(is_null($value)){
					$rows []= array(0);
				} else if(in_array(strtolower(strval($value)),array('0','off','false','no'),true) === false){
					throw new UnsupportedError('Foreign key enforcement is not supported by the native SQLite driver');
				} else {
					$columns = array();
				}
				break;
			case 'integrity_check':
			case 'quick_check':
				foreach($this->check() as $problem){
					$rows []= array($problem);
				}
				break;
			default:
				$columns = array();
		}
		if(empty($columns) === false){
			yield 'columns' => $columns;
			foreach($rows as $row){
				yield 'row' => array_combine($columns,$row);
			}
		}
		yield 'result' => array(0,null,null);
	}
	private function check() : array {
		$problems = array();
		$used = array();
		$mark = function(int $page,string $owner) use(&$used,&$problems) : bool {
			if($page < 1 or $page > $this->pager->count){
				$problems []= 'invalid page number '.$page.' in '.$owner;
				return false;
			} else if(array_key_exists($page,$used)){
				$problems []= 'page '.$page.' is referenced by '.$used[$page].' and '.$owner;
				return false;
			}
			$used[$page] = $owner;
			return true;
		};
		$chain = function(string $cell,int $type,string $owner) use($mark) : void {
			if($type === Btree::INTERIOR_TABLE){
				return;
			}
			$offset = $type === Btree::INTERIOR_INDEX ? 4 : 0;
			$size = Record::read($cell,$offset);
			if($type === Btree::LEAF_TABLE){
				Record::read($cell,$offset);
			}
			if($this->tree->local($size,$type === Btree::LEAF_TABLE) < $size){
				$next = unpack('N',$cell,strlen($cell) - 4)[1];
				while($next !== 0 and $mark($next,$owner.' overflow')){
					$next = unpack('N',$this->pager->get($next))[1];
				}
			}
		};
		$walk = function(int $number,string $owner,int $depth,array & $leaves,array & $keys) use(&$walk,$mark,$chain,&$problems) : void {
			if($depth > 64 or $mark($number,$owner) === false){
				return;
			}
			try {
				$page = $this->tree->load($number);
			} catch(\Throwable $error){
				$problems []= 'page '.$number.' of '.$owner.' is malformed';
				return;
			}
			foreach($page['cells'] as $position => $cell){
				$chain($cell,$page['type'],$owner);
				if($page['type'] < 8){
					$walk(unpack('N',$cell)[1],$owner,$depth + 1,$leaves,$keys);
				}
				if($page['type'] !== Btree::INTERIOR_TABLE){
					$keys []= $page['keys'][$position];
				}
			}
			if($page['type'] < 8){
				$walk($page['right'],$owner,$depth + 1,$leaves,$keys);
			} else {
				$leaves[$depth] = true;
			}
		};
		$trees = $this->pager->count === 0 ? array() : array('sqlite_master'=>array(1,true,null));
		foreach($this->schema['tables'] as $key => $table){
			if($key !== 'sqlite_master' and $table['root'] > 0){
				$trees['table '.$table['name']] = array($table['root'],true,null);
			}
		}
		foreach($this->schema['indexes'] as list($owner,$index)){
			$trees['index '.$index['name']] = array($index['root'],false,'table '.$this->schema['tables'][$owner]['name']);
		}
		if($this->pager->count === 0){
			return array('ok');
		}
		$counts = array();
		foreach($trees as $owner => list($root,$isTable,$parent)){
			$leaves = array();
			$keys = array();
			$walk($root,$owner,0,$leaves,$keys);
			if(count($leaves) > 1){
				$problems []= 'the leaves of '.$owner.' are not at the same depth';
			}
			for($i = 1;$i < count($keys);$i++){
				if($isTable ? $keys[$i - 1] >= $keys[$i] : (Record::order($keys[$i - 1],$keys[$i]) >= 0 and count($keys[$i - 1]) === count($keys[$i]))){
					$problems []= 'the entries of '.$owner.' are out of order';
					break;
				}
			}
			$counts[$owner] = count($keys);
			if(is_null($parent) === false and array_key_exists($parent,$counts) and $counts[$parent] !== $counts[$owner]){
				$problems []= 'wrong number of entries in '.$owner;
			}
		}
		$trunk = $this->pager->field(32);
		$free = 0;
		while($trunk !== 0 and $mark($trunk,'freelist')){
			$data = $this->pager->get($trunk);
			list(,$trunk,$leaves) = unpack('N2',$data);
			$free += 1 + $leaves;
			foreach($leaves > 0 ? unpack('N'.min($leaves,intdiv($this->pager->usable,4) - 2),$data,8) : array() as $leaf){
				$mark($leaf,'freelist');
			}
		}
		if($free !== $this->pager->field(36)){
			$problems []= 'freelist count is '.$this->pager->field(36).' but '.$free.' pages are on the freelist';
		}
		$pending = intdiv(Pager::PENDING,$this->pager->pageSize) + 1;
		for($page = 1;$page <= $this->pager->count;$page++){
			if(array_key_exists($page,$used) === false and $page !== $pending){
				$problems []= 'page '.$page.' is never used';
				if(count($problems) > 100){
					break;
				}
			}
		}
		return empty($problems) ? array('ok') : $problems;
	}
}

?>