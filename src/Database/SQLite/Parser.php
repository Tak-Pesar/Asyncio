<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Database\SQLite;

use Tak\Asyncio\Database\Errors\QueryError;

use Tak\Asyncio\Database\Errors\UnsupportedError;

final class Parser {
	public const array RESERVED = array('ADD','ALL','ALTER','AND','AS','AUTOINCREMENT','BETWEEN','CASE','CHECK','COLLATE','COMMIT','CONSTRAINT','CREATE','CROSS','DEFAULT','DEFERRABLE','DELETE','DISTINCT','DROP','ELSE','ESCAPE','EXCEPT','EXISTS','FOREIGN','FROM','FULL','GROUP','HAVING','IN','INDEX','INNER','INSERT','INTERSECT','INTO','IS','ISNULL','JOIN','LEFT','LIMIT','NATURAL','NOT','NOTNULL','NULL','ON','OR','ORDER','OUTER','PRIMARY','REFERENCES','RETURNING','RIGHT','SELECT','SET','TABLE','THEN','TO','TRANSACTION','UNION','UNIQUE','UPDATE','USING','VALUES','WHEN','WHERE');
	public const string PATTERN = '#\s+|--[^\n]*|/\*.*?(?:\*/|$)|(?<blob>[xX]\'[0-9a-fA-F]*\')|(?<string>\'(?:[^\']|\'\')*\')|(?<quoted>"(?:[^"]|"")*"|`(?:[^`]|``)*`|\[[^\]]*\])|(?<number>0[xX][0-9a-fA-F]+|(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?)|(?<word>[A-Za-z_\x80-\xff][A-Za-z0-9_$\x80-\xff]*)|(?<parameter>\?\d*|[:@$][A-Za-z_][A-Za-z0-9_]*)|(?<operator>\|\||<<|>>|<=|>=|==|!=|<>|[-+*/%&|~<>=(),.;])#As';

	private array $tokens = array();
	private int $position = 0;
	private int $parameters = 0;
	private array $names = array();

	private function __construct(private readonly string $sql){
		$offset = 0;
		$length = strlen($sql);
		while($offset < $length){
			if(preg_match(self::PATTERN,$sql,$match,PREG_UNMATCHED_AS_NULL,$offset) !== 1){
				throw new QueryError('unrecognized token: "'.substr($sql,$offset,16).'"',1,null,$sql);
			}
			$end = $offset + strlen($match[0]);
			foreach(array('blob','string','quoted','number','word','parameter','operator') as $kind){
				if(is_null($match[$kind]) === false){
					$text = $match[$kind];
					$value = match($kind){
						'blob' => new Blob(hex2bin(strlen($text) % 2 === 1 ? substr($text,2,-1) : throw new QueryError('unrecognized token: "'.$text.'"',1,null,$sql))),
						'string' => str_replace(chr(39).chr(39),chr(39),substr($text,1,-1)),
						'quoted' => $text[0] === chr(91) ? substr($text,1,-1) : str_replace($text[0].$text[0],$text[0],substr($text,1,-1)),
						'number' => self::number($text),
						default => $text
					};
					$this->tokens []= array($kind,$value,$offset,$end,$kind === 'quoted' && $text[0] === chr(34));
					break;
				}
			}
			$offset = $end;
		}
		$this->tokens []= array('end',strval(null),$length,$length,false);
	}
	private static function number(string $text) : int | float {
		if(strlen($text) > 2 and ($text[1] === 'x' or $text[1] === 'X')){
			$digits = ltrim(substr($text,2),'0');
			return strlen($digits) > 16 ? throw new QueryError('hex literal too big: '.$text,1) : intval(unpack('J',str_pad(hex2bin(strlen($digits) % 2 ? '0'.$digits : $digits),8,chr(0),STR_PAD_LEFT))[1]);
		}
		if(ctype_digit($text)){
			$number = Record::numeric($text);
			return is_null($number) ? floatval($text) : $number;
		}
		return floatval($text);
	}
	public static function parse(string $sql) : array {
		$parser = new self($sql);
		$statements = array();
		while(true){
			while($parser->operator(chr(59)));
			if($parser->peek()[0] === 'end'){
				break;
			}
			$statements []= $parser->statement();
			if($parser->peek()[0] !== 'end' and $parser->operator(chr(59)) === false){
				$parser->fail();
			}
		}
		return $statements;
	}
	public static function table(string $sql) : array {
		$parser = new self($sql);
		$parser->expect('CREATE');
		$parser->accept('TEMP') or $parser->accept('TEMPORARY');
		if($parser->accept('VIRTUAL')){
			throw new UnsupportedError('Virtual tables are not supported');
		}
		$parser->expect('TABLE');
		return $parser->createTable(0);
	}
	public static function index(string $sql) : array {
		$parser = new self($sql);
		$parser->expect('CREATE');
		$unique = $parser->accept('UNIQUE');
		$parser->expect('INDEX');
		return $parser->createIndex(0,$unique);
	}
	private function peek(int $ahead = 0) : array {
		return $this->tokens[min($this->position + $ahead,count($this->tokens) - 1)];
	}
	private function next() : array {
		$token = $this->peek();
		if($this->position < count($this->tokens) - 1){
			$this->position++;
		}
		return $token;
	}
	private function fail(? string $message = null) : never {
		$token = $this->peek();
		$near = $token[0] === 'end' ? 'incomplete input' : 'near "'.substr($this->sql,$token[2],$token[3] - $token[2]).'": syntax error';
		throw new QueryError($message ?? $near,1,null,$this->sql);
	}
	private function is(string ...$words) : bool {
		$token = $this->peek();
		return $token[0] === 'word' and in_array(strtoupper($token[1]),$words,true);
	}
	private function accept(string ...$words) : bool {
		foreach($words as $index => $word){
			$token = $this->peek($index);
			if($token[0] !== 'word' or strtoupper($token[1]) !== $word){
				return false;
			}
		}
		$this->position += count($words);
		return true;
	}
	private function expect(string ...$words) : void {
		$this->accept(...$words) or $this->fail();
	}
	private function symbol(string $operator) : bool {
		$token = $this->peek();
		return $token[0] === 'operator' and $token[1] === $operator;
	}
	private function operator(string $operator) : bool {
		if($this->symbol($operator)){
			$this->position++;
			return true;
		}
		return false;
	}
	private function need(string $operator) : void {
		$this->operator($operator) or $this->fail();
	}
	private function identifier(bool $strict = true) : string {
		$token = $this->peek();
		if($token[0] === 'quoted' or $token[0] === 'string' or ($token[0] === 'word' and ($strict === false or in_array(strtoupper($token[1]),self::RESERVED,true) === false))){
			$this->position++;
			return strval($token[1]);
		}
		$this->fail();
	}
	private function name() : string {
		$name = $this->identifier();
		if($this->operator(chr(46))){
			if(in_array(strtolower($name),array('main','temp'),true) === false){
				throw new QueryError('unknown database '.$name,1,null,$this->sql);
			}
			$name = $this->identifier();
		}
		return $name;
	}
	private function unsupported(string $feature) : never {
		throw new UnsupportedError($feature.' is not supported by the native SQLite driver');
	}
	private function statement() : array {
		$start = $this->peek()[2];
		if($this->accept('EXPLAIN')){
			$this->unsupported('EXPLAIN');
		} else if($this->is('SELECT') or $this->is('VALUES')){
			return $this->select();
		} else if($this->is('WITH')){
			$this->unsupported('A common table expression');
		} else if($this->is('INSERT') or $this->is('REPLACE')){
			return $this->insert();
		} else if($this->accept('UPDATE')){
			return $this->update();
		} else if($this->accept('DELETE')){
			return $this->delete();
		} else if($this->accept('CREATE')){
			$temporary = ($this->accept('TEMP') or $this->accept('TEMPORARY'));
			if($this->accept('TABLE')){
				$temporary and $this->unsupported('A temporary table');
				return $this->createTable($start);
			} else if($this->accept('UNIQUE','INDEX')){
				return $this->createIndex($start,true);
			} else if($this->accept('INDEX')){
				return $this->createIndex($start,false);
			} else if($this->is('VIEW') or $this->is('TRIGGER') or $this->is('VIRTUAL')){
				$this->unsupported('CREATE '.strtoupper($this->peek()[1]));
			}
			$this->fail();
		} else if($this->accept('DROP')){
			$what = $this->accept('TABLE') ? 'table' : ($this->accept('INDEX') ? 'index' : null);
			if(is_null($what)){
				if($this->is('VIEW') or $this->is('TRIGGER')){
					$this->unsupported('DROP '.strtoupper($this->peek()[1]));
				}
				$this->fail();
			}
			$exists = $this->accept('IF','EXISTS');
			return array('kind'=>'drop','what'=>$what,'exists'=>$exists,'name'=>$this->name());
		} else if($this->accept('ALTER')){
			$this->expect('TABLE');
			$table = $this->name();
			if($this->accept('ADD')){
				$this->accept('COLUMN');
				$from = $this->peek()[2];
				$column = $this->column($uniques);
				$text = rtrim(substr($this->sql,$from,$this->tokens[$this->position - 1][3] - $from));
				return array('kind'=>'alter','table'=>$table,'column'=>$column,'text'=>$text,'unique'=>empty($uniques) === false);
			}
			$this->unsupported('This form of ALTER TABLE');
		} else if($this->accept('BEGIN')){
			$mode = 'DEFERRED';
			foreach(array('DEFERRED','IMMEDIATE','EXCLUSIVE') as $candidate){
				if($this->accept($candidate)){
					$mode = $candidate;
				}
			}
			$this->accept('TRANSACTION');
			return array('kind'=>'begin','mode'=>$mode);
		} else if($this->accept('COMMIT') or $this->accept('END')){
			$this->accept('TRANSACTION');
			return array('kind'=>'commit');
		} else if($this->accept('ROLLBACK')){
			$this->accept('TRANSACTION');
			if($this->accept('TO')){
				$this->accept('SAVEPOINT');
				return array('kind'=>'rollback','savepoint'=>$this->identifier(false));
			}
			return array('kind'=>'rollback','savepoint'=>null);
		} else if($this->accept('SAVEPOINT')){
			return array('kind'=>'savepoint','name'=>$this->identifier(false));
		} else if($this->accept('RELEASE')){
			$this->accept('SAVEPOINT');
			return array('kind'=>'release','name'=>$this->identifier(false));
		} else if($this->accept('PRAGMA')){
			$name = strtolower($this->name());
			$value = null;
			if($this->operator(chr(61))){
				$value = $this->pragma();
			} else if($this->operator(chr(40))){
				$value = $this->pragma();
				$this->need(chr(41));
			}
			return array('kind'=>'pragma','name'=>$name,'value'=>$value);
		} else if($this->is('VACUUM') or $this->is('ATTACH') or $this->is('DETACH') or $this->is('ANALYZE') or $this->is('REINDEX')){
			$this->unsupported(strtoupper($this->peek()[1]));
		}
		$this->fail();
	}
	private function pragma() : mixed {
		$sign = $this->operator(chr(45)) ? -1 : 1;
		$sign === 1 and $this->operator(chr(43));
		$token = $this->next();
		return match($token[0]){
			'number' => $token[1] * $sign,
			'word' , 'string' , 'quoted' => strval($token[1]),
			default => $this->fail()
		};
	}
	private function select() : array {
		if($this->accept('VALUES')){
			$this->unsupported('A bare VALUES clause');
		}
		$this->expect('SELECT');
		$distinct = $this->accept('DISTINCT');
		$distinct or $this->accept('ALL');
		$columns = array();
		do {
			if($this->operator(chr(42))){
				$columns []= array('star'=>true);
			} else if(in_array($this->peek()[0],array('word','quoted'),true) and $this->peek(1)[1] === chr(46) and $this->peek(2)[1] === chr(42) and $this->peek(2)[0] === 'operator'){
				$columns []= array('star'=>strval($this->next()[1]));
				$this->position += 2;
			} else {
				$from = $this->peek()[2];
				$expression = $this->expression();
				$text = substr($this->sql,$from,$this->tokens[$this->position - 1][3] - $from);
				$alias = null;
				if($this->accept('AS')){
					$alias = $this->identifier(false);
				} else if(in_array($this->peek()[0],array('quoted','string'),true) or ($this->peek()[0] === 'word' and in_array(strtoupper($this->peek()[1]),self::RESERVED,true) === false)){
					$alias = $this->identifier();
				}
				$columns []= array('star'=>false,'expression'=>$expression,'alias'=>$alias,'text'=>$text);
			}
		} while($this->operator(chr(44)));
		$from = array();
		if($this->accept('FROM')){
			$join = 'inner';
			while(true){
				if($this->symbol(chr(40))){
					$this->unsupported('A subquery in FROM');
				}
				$table = $this->name();
				$alias = $table;
				if($this->accept('AS')){
					$alias = $this->identifier(false);
				} else if(in_array($this->peek()[0],array('quoted','string'),true) or ($this->peek()[0] === 'word' and in_array(strtoupper($this->peek()[1]),array_merge(self::RESERVED,array('LIMIT','OFFSET','INDEXED')),true) === false)){
					$alias = $this->identifier();
				}
				if($this->accept('INDEXED','BY')){
					$this->identifier(false);
				} else {
					$this->accept('NOT','INDEXED');
				}
				$on = null;
				if(empty($from) === false){
					if($this->accept('ON')){
						$on = $this->expression();
					} else if($this->is('USING')){
						$this->unsupported('JOIN USING');
					}
				}
				$from []= array('table'=>$table,'alias'=>$alias,'join'=>$join,'on'=>$on);
				if($this->operator(chr(44))){
					$join = 'inner';
				} else if($this->is('NATURAL') or $this->is('RIGHT') or $this->is('FULL')){
					$this->unsupported(strtoupper($this->peek()[1]).' JOIN');
				} else if($this->accept('LEFT')){
					$this->accept('OUTER');
					$this->expect('JOIN');
					$join = 'left';
				} else if($this->accept('INNER','JOIN') or $this->accept('CROSS','JOIN') or $this->accept('JOIN')){
					$join = 'inner';
				} else {
					break;
				}
			}
		}
		$where = $this->accept('WHERE') ? $this->expression() : null;
		$group = array();
		$having = null;
		if($this->accept('GROUP','BY')){
			do {
				$group []= $this->expression();
			} while($this->operator(chr(44)));
		}
		if($this->accept('HAVING')){
			$having = $this->expression();
		}
		if($this->is('UNION') or $this->is('EXCEPT') or $this->is('INTERSECT') or $this->is('WINDOW')){
			$this->unsupported('A compound SELECT');
		}
		$order = array();
		if($this->accept('ORDER','BY')){
			do {
				$expression = $this->expression();
				$descending = $this->accept('DESC');
				$descending or $this->accept('ASC');
				$nulls = null;
				if($this->accept('NULLS')){
					$nulls = $this->accept('FIRST') ? 'first' : ($this->accept('LAST') ? 'last' : $this->fail());
				}
				$order []= array($expression,$descending,$nulls);
			} while($this->operator(chr(44)));
		}
		$limit = null;
		$offset = null;
		if($this->accept('LIMIT')){
			$limit = $this->expression();
			if($this->accept('OFFSET')){
				$offset = $this->expression();
			} else if($this->operator(chr(44))){
				$offset = $limit;
				$limit = $this->expression();
			}
		}
		return array('kind'=>'select','distinct'=>$distinct,'columns'=>$columns,'from'=>$from,'where'=>$where,'group'=>$group,'having'=>$having,'order'=>$order,'limit'=>$limit,'offset'=>$offset);
	}
	private function conflict() : ? string {
		if($this->accept('OR')){
			foreach(array('ROLLBACK','ABORT','FAIL','IGNORE','REPLACE') as $policy){
				if($this->accept($policy)){
					return $policy;
				}
			}
			$this->fail();
		}
		return null;
	}
	private function assignments() : array {
		$set = array();
		do {
			if($this->symbol(chr(40))){
				$this->unsupported('A row value assignment');
			}
			$column = $this->identifier();
			$this->need(chr(61));
			$set []= array($column,$this->expression());
		} while($this->operator(chr(44)));
		return $set;
	}
	private function insert() : array {
		if($this->accept('REPLACE')){
			$conflict = 'REPLACE';
		} else {
			$this->expect('INSERT');
			$conflict = $this->conflict() ?? 'ABORT';
		}
		$this->expect('INTO');
		$table = $this->name();
		if($this->accept('AS')){
			$this->identifier();
		}
		$columns = null;
		if($this->operator(chr(40))){
			$columns = array();
			do {
				$columns []= $this->identifier();
			} while($this->operator(chr(44)));
			$this->need(chr(41));
		}
		$rows = null;
		$select = null;
		if($this->accept('DEFAULT','VALUES')){
			$rows = array(array());
			$columns = array();
		} else if($this->accept('VALUES')){
			$rows = array();
			do {
				$this->need(chr(40));
				$row = array();
				do {
					$row []= $this->expression();
				} while($this->operator(chr(44)));
				$this->need(chr(41));
				$rows []= $row;
			} while($this->operator(chr(44)));
		} else if($this->is('SELECT')){
			$select = $this->select();
		} else {
			$this->fail();
		}
		$upsert = array();
		while($this->accept('ON','CONFLICT')){
			$target = null;
			if($this->operator(chr(40))){
				$target = array();
				do {
					$target []= $this->identifier();
					$this->accept('ASC') or $this->accept('DESC');
				} while($this->operator(chr(44)));
				$this->need(chr(41));
				if($this->is('WHERE')){
					$this->unsupported('A partial index conflict target');
				}
			}
			$this->expect('DO');
			if($this->accept('NOTHING')){
				$upsert []= array('target'=>$target,'action'=>'nothing','set'=>array(),'where'=>null);
			} else {
				$this->expect('UPDATE','SET');
				$set = $this->assignments();
				$upsert []= array('target'=>$target,'action'=>'update','set'=>$set,'where'=>$this->accept('WHERE') ? $this->expression() : null);
			}
		}
		if($this->is('RETURNING')){
			$this->unsupported('RETURNING');
		}
		return array('kind'=>'insert','conflict'=>$conflict,'table'=>$table,'columns'=>$columns,'rows'=>$rows,'select'=>$select,'upsert'=>$upsert);
	}
	private function update() : array {
		$conflict = $this->conflict() ?? 'ABORT';
		$table = $this->name();
		$this->expect('SET');
		$set = $this->assignments();
		if($this->is('FROM')){
			$this->unsupported('UPDATE FROM');
		}
		$where = $this->accept('WHERE') ? $this->expression() : null;
		if($this->is('RETURNING') or $this->is('ORDER') or $this->is('LIMIT')){
			$this->unsupported(strtoupper($this->peek()[1]).' on UPDATE');
		}
		return array('kind'=>'update','conflict'=>$conflict,'table'=>$table,'set'=>$set,'where'=>$where);
	}
	private function delete() : array {
		$this->expect('FROM');
		$table = $this->name();
		$where = $this->accept('WHERE') ? $this->expression() : null;
		if($this->is('RETURNING') or $this->is('ORDER') or $this->is('LIMIT')){
			$this->unsupported(strtoupper($this->peek()[1]).' on DELETE');
		}
		return array('kind'=>'delete','table'=>$table,'where'=>$where);
	}
	private function type() : string {
		$parts = array();
		while(($this->peek()[0] === 'word' and in_array(strtoupper($this->peek()[1]),array('CONSTRAINT','PRIMARY','NOT','NULL','UNIQUE','CHECK','DEFAULT','COLLATE','REFERENCES','GENERATED','AS'),true) === false) or $this->peek()[0] === 'quoted'){
			$parts []= strval($this->next()[1]);
		}
		$type = implode(chr(32),$parts);
		if($parts and $this->operator(chr(40))){
			$arguments = array();
			do {
				$sign = $this->operator(chr(45)) ? chr(45) : ($this->operator(chr(43)) ? chr(43) : strval(null));
				$token = $this->next();
				$arguments []= $sign.substr($this->sql,$token[2],$token[3] - $token[2]);
			} while($this->operator(chr(44)));
			$this->need(chr(41));
			$type .= chr(40).implode(chr(44),$arguments).chr(41);
		}
		return $type;
	}
	private function resolution() : void {
		if($this->accept('ON','CONFLICT')){
			$this->next();
		}
	}
	private function references() : void {
		$this->name();
		if($this->operator(chr(40))){
			do {
				$this->identifier();
			} while($this->operator(chr(44)));
			$this->need(chr(41));
		}
		while(true){
			if($this->accept('ON')){
				$this->next();
				if($this->accept('SET')){
					$this->next();
				} else if($this->accept('NO')){
					$this->expect('ACTION');
				} else {
					$this->next();
				}
			} else if($this->accept('MATCH')){
				$this->next();
			} else if($this->accept('NOT','DEFERRABLE') or $this->accept('DEFERRABLE')){
				if($this->accept('INITIALLY')){
					$this->next();
				}
			} else {
				break;
			}
		}
	}
	private function column(? array & $uniques) : array {
		$uniques ??= array();
		$column = array('name'=>$this->identifier(false),'type'=>$this->type(),'notnull'=>false,'primary'=>false,'descending'=>false,'autoincrement'=>false,'default'=>null,'text'=>null,'collation'=>'BINARY','checks'=>array(),'generated'=>false);
		while(true){
			if($this->accept('CONSTRAINT')){
				$this->identifier(false);
			}
			if($this->accept('PRIMARY','KEY')){
				$column['primary'] = true;
				$column['descending'] = $this->accept('DESC');
				$column['descending'] or $this->accept('ASC');
				$this->resolution();
				$column['autoincrement'] = $this->accept('AUTOINCREMENT');
				$uniques []= array('primary'=>true,'columns'=>array(array($column['name'],null,$column['descending'])));
			} else if($this->accept('NOT','NULL')){
				$column['notnull'] = true;
				$this->resolution();
			} else if($this->accept('NULL')){
				$this->resolution();
			} else if($this->accept('UNIQUE')){
				$this->resolution();
				$uniques []= array('primary'=>false,'columns'=>array(array($column['name'],null,false)));
			} else if($this->accept('CHECK')){
				$this->need(chr(40));
				$column['checks'] []= $this->expression();
				$this->need(chr(41));
			} else if($this->accept('DEFAULT')){
				$from = $this->peek()[2];
				if($this->operator(chr(40))){
					$column['default'] = $this->expression();
					$this->need(chr(41));
				} else {
					$column['default'] = $this->unary();
					if($column['default'][0] === 'column'){
						$column['default'] = array('literal',$column['default'][2]);
					}
				}
				$column['text'] = substr($this->sql,$from,$this->tokens[$this->position - 1][3] - $from);
			} else if($this->accept('COLLATE')){
				$column['collation'] = strtoupper($this->identifier(false));
			} else if($this->accept('REFERENCES')){
				$this->references();
			} else if($this->is('GENERATED') or $this->is('AS')){
				$this->accept('GENERATED','ALWAYS');
				$this->expect('AS');
				$this->need(chr(40));
				$this->expression();
				$this->need(chr(41));
				$this->accept('STORED') or $this->accept('VIRTUAL');
				$column['generated'] = true;
			} else {
				break;
			}
		}
		return $column;
	}
	private function indexed() : array {
		$columns = array();
		$this->need(chr(40));
		do {
			$token = $this->peek();
			$following = $this->peek(1);
			if(in_array($token[0],array('word','quoted','string'),true) and ($following[0] === 'operator' and in_array($following[1],array(chr(44),chr(41)),true) or $following[0] === 'word' and in_array(strtoupper($following[1]),array('COLLATE','ASC','DESC'),true))){
				$name = strval($this->next()[1]);
			} else {
				$this->expression();
				$name = null;
			}
			$collation = $this->accept('COLLATE') ? strtoupper($this->identifier(false)) : null;
			$descending = $this->accept('DESC');
			$descending or $this->accept('ASC');
			$columns []= array($name,$collation,$descending);
		} while($this->operator(chr(44)));
		$this->need(chr(41));
		return $columns;
	}
	private function createTable(int $start) : array {
		$exists = $this->accept('IF','NOT','EXISTS');
		$from = $this->peek()[2];
		$name = $this->name();
		if($this->is('AS')){
			$this->unsupported('CREATE TABLE AS SELECT');
		}
		$this->need(chr(40));
		$columns = array();
		$uniques = array();
		$checks = array();
		$constraints = false;
		$comma = 0;
		$close = null;
		do {
			if($this->is('CONSTRAINT') or $this->is('PRIMARY') or $this->is('UNIQUE') or $this->is('CHECK') or $this->is('FOREIGN')){
				$close ??= $comma;
				$constraints = true;
				if($this->accept('CONSTRAINT')){
					$this->identifier(false);
				}
				if($this->accept('PRIMARY','KEY')){
					$list = $this->indexed();
					$this->resolution();
					$uniques []= array('primary'=>true,'columns'=>$list);
				} else if($this->accept('UNIQUE')){
					$list = $this->indexed();
					$this->resolution();
					$uniques []= array('primary'=>false,'columns'=>$list);
				} else if($this->accept('CHECK')){
					$this->need(chr(40));
					$checks []= $this->expression();
					$this->need(chr(41));
				} else if($this->accept('FOREIGN','KEY')){
					$this->indexed();
					$this->expect('REFERENCES');
					$this->references();
				} else {
					$this->fail();
				}
			} else if($constraints){
				$this->fail();
			} else {
				$columns []= $this->column($uniques);
			}
			$comma = $this->peek()[2];
		} while($this->operator(chr(44)));
		$close ??= $this->peek()[2];
		$this->need(chr(41));
		$options = array('rowid'=>true,'strict'=>false);
		do {
			if($this->accept('WITHOUT')){
				strtoupper($this->identifier(false)) === 'ROWID' or $this->fail();
				$options['rowid'] = false;
			} else if($this->accept('STRICT')){
				$options['strict'] = true;
			}
		} while($this->operator(chr(44)));
		$end = $this->tokens[$this->position - 1][3];
		return array('kind'=>'create_table','name'=>$name,'exists'=>$exists,'columns'=>$columns,'uniques'=>$uniques,'checks'=>$checks,'options'=>$options,'sql'=>'CREATE TABLE '.substr($this->sql,$from,$end - $from),'close'=>$close - $from + 13);
	}
	private function createIndex(int $start,bool $unique) : array {
		$exists = $this->accept('IF','NOT','EXISTS');
		$from = $this->peek()[2];
		$name = $this->name();
		$this->expect('ON');
		$table = $this->identifier();
		$columns = $this->indexed();
		$partial = false;
		if($this->accept('WHERE')){
			$this->expression();
			$partial = true;
		}
		$end = $this->tokens[$this->position - 1][3];
		return array('kind'=>'create_index','name'=>$name,'table'=>$table,'unique'=>$unique,'exists'=>$exists,'columns'=>$columns,'partial'=>$partial,'sql'=>'CREATE '.($unique ? 'UNIQUE ' : strval(null)).'INDEX '.substr($this->sql,$from,$end - $from));
	}
	private function expression() : array {
		$left = $this->conjunction();
		while($this->accept('OR')){
			$left = array('logic','OR',$left,$this->conjunction());
		}
		return $left;
	}
	private function conjunction() : array {
		$left = $this->negation();
		while($this->accept('AND')){
			$left = array('logic','AND',$left,$this->negation());
		}
		return $left;
	}
	private function negation() : array {
		if($this->accept('NOT')){
			if($this->is('EXISTS')){
				$this->unsupported('A subquery');
			}
			return array('not',$this->negation());
		}
		return $this->equality();
	}
	private function equality() : array {
		$left = $this->comparison();
		while(true){
			if($this->operator(chr(61)) or $this->operator('==')){
				$left = array('binary',chr(61),$left,$this->comparison());
			} else if($this->operator('!=') or $this->operator('<>')){
				$left = array('binary','!=',$left,$this->comparison());
			} else if($this->accept('IS')){
				$negated = $this->accept('NOT');
				if($this->accept('DISTINCT','FROM')){
					$negated = ($negated === false);
				}
				$left = array('is',$left,$this->comparison(),$negated);
			} else if($this->accept('ISNULL')){
				$left = array('isnull',$left,false);
			} else if($this->accept('NOTNULL') or $this->accept('NOT','NULL')){
				$left = array('isnull',$left,true);
			} else {
				$negated = false;
				if($this->is('NOT') and in_array(strtoupper(strval($this->peek(1)[1])),array('IN','LIKE','GLOB','BETWEEN','REGEXP','MATCH'),true)){
					$this->position++;
					$negated = true;
				}
				if($this->accept('IN')){
					$this->need(chr(40));
					$list = array();
					if($this->is('SELECT')){
						$this->unsupported('A subquery');
					} else if($this->symbol(chr(41)) === false){
						do {
							$list []= $this->expression();
						} while($this->operator(chr(44)));
					}
					$this->need(chr(41));
					$left = array('in',$left,$list,$negated);
				} else if($this->is('LIKE') or $this->is('GLOB')){
					$kind = strtoupper($this->next()[1]);
					$pattern = $this->comparison();
					$escape = $this->accept('ESCAPE') ? $this->comparison() : null;
					$left = array('like',$left,$pattern,$escape,$negated,$kind);
				} else if($this->accept('BETWEEN')){
					$low = $this->comparison();
					$this->expect('AND');
					$left = array('between',$left,$low,$this->comparison(),$negated);
				} else if($this->is('REGEXP') or $this->is('MATCH')){
					$this->unsupported(strtoupper($this->peek()[1]));
				} else {
					return $left;
				}
			}
		}
	}
	private function comparison() : array {
		$left = $this->bitwise();
		while(true){
			foreach(array('<=','>=',chr(60),chr(62)) as $operator){
				if($this->operator($operator)){
					$left = array('binary',$operator,$left,$this->bitwise());
					continue 2;
				}
			}
			return $left;
		}
	}
	private function bitwise() : array {
		$left = $this->additive();
		while(true){
			foreach(array('<<','>>',chr(38),chr(124)) as $operator){
				if($this->operator($operator)){
					$left = array('binary',$operator,$left,$this->additive());
					continue 2;
				}
			}
			return $left;
		}
	}
	private function additive() : array {
		$left = $this->multiplicative();
		while(true){
			foreach(array(chr(43),chr(45)) as $operator){
				if($this->operator($operator)){
					$left = array('binary',$operator,$left,$this->multiplicative());
					continue 2;
				}
			}
			return $left;
		}
	}
	private function multiplicative() : array {
		$left = $this->concatenation();
		while(true){
			foreach(array(chr(42),chr(47),chr(37)) as $operator){
				if($this->operator($operator)){
					$left = array('binary',$operator,$left,$this->concatenation());
					continue 2;
				}
			}
			return $left;
		}
	}
	private function concatenation() : array {
		$left = $this->collation();
		while($this->operator('||')){
			$left = array('binary','||',$left,$this->collation());
		}
		return $left;
	}
	private function collation() : array {
		$left = $this->unary();
		while($this->accept('COLLATE')){
			$left = array('collate',$left,strtoupper($this->identifier(false)));
		}
		return $left;
	}
	private function unary() : array {
		foreach(array(chr(45),chr(43),chr(126)) as $operator){
			if($this->operator($operator)){
				$operand = $this->unary();
				if($operator === chr(45) and $operand[0] === 'literal' and (is_int($operand[1]) or is_float($operand[1]))){
					return array('literal',$operand[1] === PHP_INT_MIN ? $operand[1] : - $operand[1]);
				}
				return array('unary',$operator,$operand);
			}
		}
		return $this->primary();
	}
	private function primary() : array {
		$token = $this->next();
		switch($token[0]){
			case 'number':
				if(is_float($token[1]) and $token[1] === 9223372036854775808.0 and substr($this->sql,$token[2],$token[3] - $token[2]) === '9223372036854775808' and $this->position > 1 and $this->tokens[$this->position - 2][1] === chr(45)){
					return array('literal',PHP_INT_MIN);
				}
			case 'string':
			case 'blob':
				return array('literal',$token[1]);
			case 'parameter':
				$text = $token[1];
				if($text === chr(63)){
					return array('parameter',$this->parameters++);
				} else if($text[0] === chr(63)){
					$this->parameters = max($this->parameters,intval(substr($text,1)));
					return array('parameter',intval(substr($text,1)) - 1);
				} else {
					if(array_key_exists($text,$this->names) === false){
						$this->names[$text] = $this->parameters++;
					}
					return array('parameter',$this->names[$text]);
				}
			case 'operator':
				if($token[1] === chr(40)){
					if($this->is('SELECT')){
						$this->unsupported('A subquery');
					}
					$expression = $this->expression();
					if($this->symbol(chr(44))){
						$this->unsupported('A row value');
					}
					$this->need(chr(41));
					return $expression;
				}
				$this->position--;
				$this->fail();
			case 'quoted':
				return $this->reference(strval($token[1]),$token[4]);
			case 'word':
				$word = strtoupper($token[1]);
				if($word === 'NULL'){
					return array('literal',null);
				} else if($word === 'TRUE' and $this->symbol(chr(46)) === false){
					return array('literal',1);
				} else if($word === 'FALSE' and $this->symbol(chr(46)) === false){
					return array('literal',0);
				} else if(in_array($word,array('CURRENT_TIMESTAMP','CURRENT_DATE','CURRENT_TIME'),true)){
					return array('call',strtolower($word),array(),false,false);
				} else if($word === 'CASE'){
					$base = $this->is('WHEN') ? null : $this->expression();
					$branches = array();
					while($this->accept('WHEN')){
						$condition = $this->expression();
						$this->expect('THEN');
						$branches []= array($condition,$this->expression());
					}
					$otherwise = $this->accept('ELSE') ? $this->expression() : null;
					$this->expect('END');
					return empty($branches) ? $this->fail() : array('case',$base,$branches,$otherwise);
				} else if($word === 'CAST'){
					$this->need(chr(40));
					$expression = $this->expression();
					$this->expect('AS');
					$type = $this->type();
					$this->need(chr(41));
					return array('cast',$expression,$type);
				} else if($word === 'EXISTS' or $word === 'RAISE'){
					$this->unsupported($word);
				} else if($this->operator(chr(40))){
					$arguments = array();
					$distinct = false;
					$star = false;
					if($this->operator(chr(42))){
						$star = true;
					} else if($this->symbol(chr(41)) === false){
						$distinct = $this->accept('DISTINCT');
						do {
							$arguments []= $this->expression();
						} while($this->operator(chr(44)));
					}
					$this->need(chr(41));
					if($this->is('FILTER') or $this->is('OVER')){
						$this->unsupported('A window function');
					}
					return array('call',strtolower($token[1]),$arguments,$distinct,$star);
				} else if(in_array($word,self::RESERVED,true)){
					$this->position--;
					$this->fail();
				}
				return $this->reference($token[1],false);
			default:
				$this->position--;
				$this->fail();
		}
	}
	private function reference(string $name,bool $quoted) : array {
		if($this->operator(chr(46))){
			$second = $this->identifier(false);
			if($this->operator(chr(46))){
				return array('column',$second,$this->identifier(false),false);
			}
			return array('column',$name,$second,false);
		}
		return array('column',null,$name,$quoted);
	}
}

?>