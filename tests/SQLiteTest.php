<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Tests;

use Tak\Asyncio\TimeoutCancellation;

use Tak\Asyncio\Database\SQLite;

use Tak\Asyncio\Database\Pool;

use Tak\Asyncio\Database\Transaction;

use Tak\Asyncio\Database\SQLite\Blob;

use Tak\Asyncio\Database\SQLite\Record;

use Tak\Asyncio\Database\SQLite\Parser;

use Tak\Asyncio\Database\Errors\QueryError;

use Tak\Asyncio\Database\Errors\CancelledError;

use Tak\Asyncio\Database\Errors\UnsupportedError;

use function Tak\Asyncio\async;

use function Tak\Asyncio\await;

use function Tak\Asyncio\delay;

function scratch(string $name,bool $fresh = true) : string {
	static $paths = array();
	$path = sys_get_temp_dir().DIRECTORY_SEPARATOR.'asyncio-'.getmypid().chr(45).$name.'.db';
	foreach($fresh ? array($path,$path.'-journal',$path.'-wal',$path.'-shm') : array() as $file){
		is_file($file) and unlink($file);
	}
	if(empty($paths)){
		register_shutdown_function(static function() use(&$paths) : void {
			foreach($paths as $path){
				foreach(array($path,$path.'-journal',$path.'-wal',$path.'-shm') as $file){
					is_file($file) and unlink($file);
				}
			}
		});
	}
	return $paths[$path] = $path;
}

function native(string $path) : \SQLite3 {
	class_exists(\SQLite3::class) || skip('The sqlite3 extension is not available as a reference implementation');
	$native = new \SQLite3($path);
	$native->enableExceptions(true);
	$native->busyTimeout(2000);
	return $native;
}

function reference(\SQLite3 $native,string $sql,array $parameters = array()) : array | int {
	$statement = $native->prepare($sql);
	foreach(array_values($parameters) as $index => $value){
		match(true){
			$value instanceof Blob => $statement->bindValue($index + 1,$value->data,SQLITE3_BLOB),
			is_null($value) => $statement->bindValue($index + 1,null,SQLITE3_NULL),
			is_int($value) => $statement->bindValue($index + 1,$value,SQLITE3_INTEGER),
			is_float($value) => $statement->bindValue($index + 1,$value,SQLITE3_FLOAT),
			default => $statement->bindValue($index + 1,$value,SQLITE3_TEXT)
		};
	}
	$result = $statement->execute();
	if($result->numColumns() === 0){
		return $native->changes();
	}
	$rows = array();
	while($row = $result->fetchArray(SQLITE3_ASSOC)){
		$rows []= $row;
	}
	return $rows;
}

function normalize(mixed $value) : mixed {
	if(is_array($value)){
		return array_map(normalize(...),$value);
	} else if(is_float($value)){
		return 'float '.sprintf('%.13e',$value);
	} else if(is_string($value) and preg_match('~[^\x20-\x7e]~',$value)){
		return 'bytes '.bin2hex($value);
	}
	return $value;
}

function mirror(SQLite $ours,\SQLite3 $native,string $sql,array $parameters = array(),bool $compare = true) : void {
	$results = array();
	foreach(array(fn() : mixed => in_array(strtoupper($sql[0]),array('S','P'),true) ? $ours->query($sql,$parameters)->all() : $ours->query($sql,$parameters)->affectedRows,fn() : mixed => reference($native,$sql,$parameters)) as $callback){
		try {
			$results []= array(true,$callback());
		} catch(QueryError | \SQLite3Exception $error){
			$results []= array(false,$error->getMessage());
		}
	}
	Suite::$assertions++;
	if($results[0][0] !== $results[1][0]){
		throw new Failed('Only one implementation failed for '.$sql.chr(10).'    ours   : '.describe($results[0][1]).chr(10).'    native : '.describe($results[1][1]));
	} else if($results[0][0] and $compare and is_array($results[0][1]) === is_array($results[1][1]) and (is_array($results[0][1]) or preg_match('~^(INSERT|UPDATE|DELETE|REPLACE)~i',$sql)) and normalize($results[0][1]) !== normalize($results[1][1])){
		$ours = $results[0][1];
		$theirs = $results[1][1];
		if(is_array($ours) and is_array($theirs) and count($ours) === count($theirs)){
			foreach($ours as $index => $row){
				if(normalize($row) !== normalize($theirs[$index])){
					$ours = $row;
					$theirs = $theirs[$index];
					break;
				}
			}
		}
		throw new Failed('The results differ for '.$sql.chr(10).'    ours   : '.describe(normalize($ours)).chr(10).'    native : '.describe(normalize($theirs)));
	}
}

test('sqlite : encodes varints , records and numbers like the file format',function() : void {
	$varints = array(0=>'00',1=>'01',127=>'7f',128=>'8100',16383=>'ff7f',16384=>'818000',0xffffffff=>'8fffffff7f',1 << 56=>'80c080808080808000',-1=>'ffffffffffffffffff',PHP_INT_MIN=>'c08080808080808000',PHP_INT_MAX=>'bfffffffffffffffff');
	foreach($varints as $value => $hex){
		same($hex,bin2hex(Record::varint($value)));
		$offset = 0;
		same($value,Record::read(hex2bin($hex),$offset));
		same(strlen($hex) >> 1,$offset);
	}
	$values = array(null,0,1,-1,127,-128,128,-32768,32767,8388607,-8388608,2147483647,-2147483648,140737488355327,-140737488355328,PHP_INT_MAX,PHP_INT_MIN,1.5,-0.0,'text','héllo',strval(null),str_repeat('x',300));
	same($values,Record::decode(Record::encode($values)));
	same('0200',bin2hex(Record::encode(array(null))));
	same('04080909',bin2hex(Record::encode(array(0,1,1),true)));
	same('04010101000101',bin2hex(Record::encode(array(0,1,1),false)));
	$decoded = Record::decode(Record::encode(array(new Blob(chr(0).chr(255)),'t')));
	truthy($decoded[0] instanceof Blob and $decoded[0]->data === chr(0).chr(255) and $decoded[1] === 't');
	$sorted = array(null,-5,-1.5,0,0.5,1,PHP_INT_MAX,1e30,strval(null),'A','a','ab',new Blob(strval(null)),new Blob('a'));
	foreach($sorted as $i => $left){
		foreach($sorted as $j => $right){
			same($i <=> $j,Record::compare($left,$right));
		}
	}
	same(0,Record::compare(1,1.0));
	same(-1,Record::compare(9007199254740993,9007199254740994.0));
	same(1,Record::compare(PHP_INT_MAX,9223372036854775000.0));
	same(-1,Record::compare(PHP_INT_MAX,9223372036854775808.0));
	same(array('1.0','0.1','1.0e+20','1.5e-07','123456789012345.0','1.0e+15','-2.5','0.0001','1.0e-05','0.0'),array_map(Record::text(...),array(1.0,0.1,1e20,1.5e-7,123456789012345.0,1e15,-2.5,0.0001,0.00001,0.0)));
	same(array(12,-7,1500.0,0.5,null,null,PHP_INT_MAX,9223372036854775808.0,PHP_INT_MIN),array_map(Record::numeric(...),array('12',' -7 ','1.5e3','.5','abc','1x','9223372036854775807','9223372036854775808','-9223372036854775808')));
	same(array('INTEGER','TEXT','BLOB','REAL','NUMERIC','INTEGER','TEXT','NUMERIC','BLOB'),array_map(Record::affinity(...),array('BIGINT','VARCHAR(20)','BLOB','DOUBLE','DECIMAL(10,2)','CHARINT','LONGTEXT','BOOLEAN',strval(null))));
	same(array(1,'abc',1.5,300000,'7',2.0,'x'),array(Record::apply('1.0','INTEGER'),Record::apply('abc','INTEGER'),Record::apply('1.5','NUMERIC'),Record::apply('3.0e+5','NUMERIC'),Record::apply(7,'TEXT'),Record::apply(2,'REAL'),Record::apply('x','REAL')));
	throws(QueryError::class,fn() : array => Parser::parse('SELEC 1'),'syntax error');
	throws(QueryError::class,fn() : array => Parser::parse('SELECT (1'),'incomplete input');
	throws(UnsupportedError::class,fn() : array => Parser::parse('SELECT 1 UNION SELECT 2'));
	throws(UnsupportedError::class,fn() : array => Parser::parse('SELECT * FROM (SELECT 1)'));
	throws(UnsupportedError::class,fn() : array => Parser::parse('WITH x AS (SELECT 1) SELECT * FROM x'));
	same(2,count(Parser::parse('SELECT 1 ; ; SELECT \'a;b\' -- trailing ; comment')));
});

test('sqlite : evaluates the supported SQL exactly like native SQLite',function() : void {
	$native = native(scratch('semantics-native'));
	$ours = new SQLite('sqlite:'.scratch('semantics'));
	$setup = array(
		array('CREATE TABLE p (id INTEGER PRIMARY KEY, name TEXT NOT NULL, age INT, score REAL, tag, born NUMERIC DEFAULT \'n/a\')',array()),
		array('CREATE TABLE q (pid INT, item TEXT, qty INT DEFAULT 1)',array()),
		array('CREATE INDEX q_pid ON q (pid)',array()),
		array('INSERT INTO p (name,age,score,tag,born) VALUES (?,?,?,?,?),(?,?,?,?,?),(?,?,?,?,?),(?,?,?,?,?)',array('Ada',36,9.5,1,'1815','Linus',31,7,'1','1969.0','Grace',31,null,null,'abc','émile',85,'8.25',new Blob('x'),1.5)),
		array('INSERT INTO p (id,name,age) VALUES (10,\'Zed\',\'31\'),(11,\'5\',NULL)',array()),
		array('INSERT INTO q VALUES (1,\'pen\',2),(1,\'ink\',1),(2,\'kernel\',NULL),(10,\'cap\',5),(99,\'ghost\',7)',array()),
		array('INSERT INTO q (pid,item) VALUES (3,\'cobol\')',array())
	);
	foreach($setup as list($sql,$parameters)){
		mirror($ours,$native,$sql,$parameters);
	}
	$queries = array(
		'SELECT 1 + 2 * 3, 7 / 2, 7.0 / 2, 7 % 3, -7 / 2, -7 % 3, 1 / 0, 5 % 0, 2 << 3, 255 >> 4, 6 & 3, 6 | 3, ~5, 1 << 64, -1 >> 70, 5.7 % 2',
		'SELECT \'a\' || \'b\' || 1 || 2.5 || NULL, \'x\' || 1.0, 10 || \'\', \'3\' + \'4\', \'3abc\' * 2, \'abc\' + 1, 1 + NULL',
		'SELECT 9223372036854775807 + 1, -9223372036854775808, 9223372036854775807 * 2, 1e3, .5, 0x10, 9223372036854775808, - 9223372036854775807 - 1',
		'SELECT 1 = 1.0, \'1\' = 1, \'a\' < \'b\', NULL = NULL, NULL IS NULL, 1 IS NOT 2, \'abc\' < 5, x\'41\' > \'zzz\', 1 <> 2, 2 >= 2, \'a\' IS \'a\', NULL IS NOT NULL, 1 IS DISTINCT FROM NULL',
		'SELECT NULL AND 0, NULL AND 1, NULL OR 1, NULL OR 0, NOT NULL, NOT 0, NOT \'abc\', 1 AND \'2x\', \'x\' OR 0',
		'SELECT 5 BETWEEN 1 AND 10, 5 NOT BETWEEN 1 AND 3, 2 IN (1,2,3), 4 IN (1,NULL), 4 NOT IN (1,2), NULL IN (1), 3 IN (), NULL NOT IN (), \'1\' IN (1), NULL BETWEEN 1 AND 2, 5 BETWEEN NULL AND 1',
		'SELECT \'Hello\' LIKE \'h%\', \'Hello\' LIKE \'_ello\', \'a%b\' LIKE \'a\\%b\' ESCAPE \'\\\', \'Hello\' GLOB \'H*\', \'Hello\' GLOB \'h*\', \'Hxllo\' GLOB \'H[a-z]llo\', \'é\' LIKE \'_\', \'É\' LIKE \'é\', \'a.c\' LIKE \'a.c\', \'abc\' LIKE \'a.c\', \'Hello\' NOT LIKE \'%z%\', NULL LIKE \'a\', \'H3llo\' GLOB \'H[^a-z]llo\', \'x\' GLOB \'?\'',
		'SELECT CASE WHEN 1 THEN \'a\' ELSE \'b\' END, CASE 3 WHEN 1 THEN \'x\' WHEN 3 THEN \'y\' END, CASE WHEN NULL THEN 1 END, CASE NULL WHEN NULL THEN 1 ELSE 2 END',
		'SELECT CAST(\'12abc\' AS INTEGER), CAST(\'1.9\' AS INTEGER), CAST(3.99 AS INT), CAST(42 AS TEXT), CAST(\'3.5e2x\' AS REAL), CAST(\'0012\' AS NUMERIC), CAST(1.0 AS NUMERIC), typeof(CAST(\'a\' AS BLOB)), CAST(-0.5 AS INTEGER), CAST(NULL AS TEXT), CAST(1e30 AS INTEGER), CAST(\' 7 \' AS INTEGER), CAST(2.5 AS TEXT), typeof(CAST(\'1.5\' AS NUMERIC))',
		'SELECT abs(-5), abs(-2.5), abs(\'x\'), abs(NULL), coalesce(NULL,NULL,3), ifnull(NULL,\'d\'), nullif(1,1), nullif(1,2), iif(1 > 2,\'y\',\'n\')',
		'SELECT length(\'héllo\'), length(x\'0102\'), length(12.5), length(NULL), lower(\'ÀBC\'), upper(\'abc\'), hex(\'AZ\'), quote(\'it\'\'s\'), quote(1.5), quote(NULL), quote(x\'ff\'), hex(12), hex(NULL)',
		'SELECT substr(\'hello\',2,3), substr(\'hello\',-3), substr(\'hello\',0,2), substr(\'hello\',2,-1), substr(\'héllo\',2,2), substr(\'hello\',10), substr(\'hello\',-10,7), substr(\'hello\',3,0), substr(\'hello\',NULL), hex(substr(x\'010203\',2))',
		'SELECT trim(\'  a  \'), ltrim(\'xxaxx\',\'x\'), rtrim(\'xxaxx\',\'x\'), trim(\'abcba\',\'ab\'), replace(\'aXbXc\',\'X\',\'--\'), replace(\'abc\',\'\',\'z\'), instr(\'hello\',\'ll\'), instr(\'hello\',\'z\'), instr(\'héllo\',\'l\'), trim(\'\ta\t\')',
		'SELECT round(2.5), round(-2.5), round(3.14159,2), round(7), min(1,2,3), max(\'a\',\'b\'), min(1,NULL), max(1,\'a\',x\'00\'), typeof(1), typeof(1.5), typeof(\'a\'), typeof(NULL), typeof(x\'00\')',
		'SELECT 1.0, 1e20, 1.5e-7, 123456789012345.0 || \'\', 0.1 + 0.2 || \'\', 1e15 || \'\', 1e14 || \'\', 100000.0 || \'\', 1.0e-5 || \'\', 1.0e-4 || \'\', 3.0e-310 || \'\', 2.5 || \'\', -1.25e-9 || \'\', 1234567.875 || \'\', 1.7976931348623157e308 || \'\'',
		'SELECT char(72,105), unicode(\'é\'), zeroblob(2) = x\'0000\', typeof(random()), length(randomblob(4)), 1 == 1, +\'5\', -\'5x\', - - 3, typeof(+\'5\')',
		'SELECT * FROM p ORDER BY id',
		'SELECT name, age FROM p WHERE age > 30 AND score IS NOT NULL ORDER BY age DESC, name',
		'SELECT name FROM p WHERE age = \'31\' ORDER BY id',
		'SELECT id FROM p WHERE name = 5',
		'SELECT id FROM p WHERE tag = 1',
		'SELECT id FROM p WHERE tag = \'1\'',
		'SELECT id, born, typeof(born), score, typeof(score), typeof(age), typeof(tag) FROM p ORDER BY id',
		'SELECT count(*), count(score), sum(age), avg(age), min(name), max(score), total(score), group_concat(name), group_concat(name,\'|\'), count(DISTINCT age), sum(DISTINCT age) FROM p',
		'SELECT sum(age), avg(score), count(*), total(age), min(age), group_concat(name) FROM p WHERE id < 0',
		'SELECT age / 10 AS decade, count(*) AS n, sum(score) FROM p GROUP BY decade HAVING n > 1 ORDER BY decade',
		'SELECT age, count(*) FROM p GROUP BY age ORDER BY age',
		'SELECT age, count(*) FROM p GROUP BY 1 HAVING count(*) > 1 AND age IS NOT NULL',
		'SELECT DISTINCT age FROM p ORDER BY 1',
		'SELECT DISTINCT typeof(tag), age IS NULL FROM p ORDER BY 1, 2',
		'SELECT name FROM p ORDER BY score DESC NULLS LAST, name LIMIT 3 OFFSET 1',
		'SELECT name FROM p ORDER BY score NULLS LAST, name DESC',
		'SELECT name, hex(tag) FROM p ORDER BY tag, id',
		'SELECT name FROM p ORDER BY age DESC, id LIMIT 2',
		'SELECT name FROM p LIMIT 2, 3',
		'SELECT name FROM p LIMIT -1 OFFSET 4',
		'SELECT p.name, q.item, q.qty FROM p JOIN q ON q.pid = p.id ORDER BY p.id, q.item',
		'SELECT p.name, q.item FROM p LEFT JOIN q ON q.pid = p.id AND q.qty > 1 ORDER BY p.id, q.item',
		'SELECT p.name, count(q.item) n, coalesce(sum(q.qty),0) t FROM p LEFT JOIN q ON q.pid = p.id GROUP BY p.id ORDER BY n DESC, p.name',
		'SELECT a.name, b.name FROM p a, p b WHERE a.id < b.id AND a.age = b.age ORDER BY 1, 2',
		'SELECT a.name x, b.item FROM p AS a INNER JOIN q AS b ON a.id = b.pid WHERE b.qty IS NULL OR b.qty >= 2 ORDER BY x, b.item',
		'SELECT rowid, _rowid_, oid, item FROM q ORDER BY rowid DESC LIMIT 2',
		'SELECT name FROM p WHERE id IN (1,3,5,10) ORDER BY id',
		'SELECT name FROM p WHERE id = \'3\'',
		'SELECT name FROM p WHERE id = 3.0',
		'SELECT name FROM p WHERE id = 3.5',
		'SELECT name FROM p WHERE id = NULL',
		'SELECT item FROM q WHERE pid = \'1\' ORDER BY item',
		'SELECT item FROM q WHERE pid = 1.0 AND qty = 2',
		'SELECT name FROM p WHERE name LIKE \'%a%\' ORDER BY id',
		'SELECT name FROM p WHERE name > \'G\' AND NOT (age < 32) ORDER BY name',
		'SELECT max(id), min(id) FROM p',
		'SELECT name, age FROM p WHERE age BETWEEN 31 AND 36 ORDER BY age, name',
		'SELECT name || \':\' || coalesce(age,\'?\') AS label FROM p ORDER BY label',
		'SELECT upper(name) AS n, length(name) FROM p ORDER BY n',
		'SELECT type, name, tbl_name FROM sqlite_master ORDER BY name',
		'SELECT name FROM sqlite_master WHERE type = \'table\' AND name = \'p\'',
		'PRAGMA table_info(p)',
		'PRAGMA table_info(q)',
		'PRAGMA table_info(missing)',
		'PRAGMA index_list(q)',
		'PRAGMA index_info(q_pid)',
		'PRAGMA user_version',
		'SELECT nope FROM p',
		'SELECT * FROM missing',
		'SELECT p.nope FROM p',
		'SELECT id FROM p, q WHERE rowid = 1',
		'SELECT name FROM p WHERE count(*) > 1',
		'SELECT nofunction(1)',
		'SELECT abs(1,2)',
		'INSERT INTO p (zzz) VALUES (1)',
		'INSERT INTO p (name) VALUES (1,2)',
		'INSERT INTO p (name) VALUES (NULL)',
		'INSERT INTO p (id,name) VALUES (1,\'dup\')',
		'INSERT INTO p (id,name) VALUES (\'x\',\'bad\')',
		'UPDATE p SET name = NULL WHERE id = 1',
		'UPDATE p SET id = 2 WHERE id = 1',
		'UPDATE p SET nope = 1',
		'DELETE FROM missing',
		'CREATE TABLE p (a)',
		'CREATE TABLE sqlite_x (a)',
		'CREATE TABLE r (a, a)',
		'CREATE TABLE r (a PRIMARY KEY, b PRIMARY KEY)',
		'CREATE INDEX q_pid ON q (item)',
		'CREATE INDEX q_bad ON q (nope)',
		'CREATE INDEX q_miss ON missing (a)',
		'DROP TABLE missing',
		'DROP INDEX missing',
		'DROP TABLE sqlite_master',
		'ALTER TABLE p ADD COLUMN name TEXT',
		'ALTER TABLE p ADD COLUMN u TEXT UNIQUE',
		'ALTER TABLE p ADD COLUMN k INTEGER PRIMARY KEY',
		'ALTER TABLE p ADD COLUMN nn TEXT NOT NULL',
		'ALTER TABLE missing ADD COLUMN a',
		'COMMIT',
		'ROLLBACK',
		'RELEASE nothing',
		'SELECT 1 +',
		'SELECT \'unterminated'
	);
	foreach($queries as $sql){
		mirror($ours,$native,$sql,array(),str_contains($sql,'random') === false);
	}
	$writes = array(
		array('UPDATE p SET age = age + 1, score = coalesce(score,0) * 2 WHERE name LIKE ?',array('%a%')),
		array('UPDATE p SET born = ?, tag = name || ? WHERE id > ?',array('2000',chr(33),3)),
		array('UPDATE OR IGNORE p SET id = id + 1',array()),
		array('UPDATE p SET id = id + 100 WHERE id >= 10',array()),
		array('INSERT OR REPLACE INTO p (id,name,age) VALUES (1,?,?)',array('Ada Lovelace',37)),
		array('INSERT INTO p (name,age) SELECT item, qty FROM q WHERE qty IS NOT NULL ORDER BY item',array()),
		array('REPLACE INTO p (id,name) VALUES (2,\'Two\'),(2,\'Deux\')',array()),
		array('INSERT INTO p DEFAULT VALUES',array()),
		array('INSERT INTO q DEFAULT VALUES',array()),
		array('ALTER TABLE q ADD COLUMN note TEXT DEFAULT \'none\'',array()),
		array('ALTER TABLE q ADD price REAL NOT NULL DEFAULT 3',array()),
		array('INSERT INTO q (pid,item,note) VALUES (4,\'chair\',NULL)',array()),
		array('CREATE UNIQUE INDEX q_item ON q (item)',array()),
		array('CREATE UNIQUE INDEX IF NOT EXISTS q_item ON q (item)',array()),
		array('CREATE UNIQUE INDEX q_pid_u ON q (pid)',array()),
		array('INSERT INTO q (pid,item) VALUES (5,\'chair\')',array()),
		array('INSERT INTO q (pid,item) VALUES (5,\'desk\') ON CONFLICT (item) DO NOTHING',array()),
		array('INSERT INTO q (pid,item,qty) VALUES (6,\'desk\',9) ON CONFLICT (item) DO UPDATE SET qty = excluded.qty + q.qty, note = \'merged\' WHERE excluded.qty > 5',array()),
		array('INSERT INTO q (pid,item,qty) VALUES (6,\'desk\',1) ON CONFLICT (item) DO UPDATE SET qty = 0 WHERE excluded.qty > 5',array()),
		array('INSERT INTO q (pid,item) VALUES (7,\'lamp\') ON CONFLICT DO NOTHING',array()),
		array('INSERT INTO q (pid,item) VALUES (7,\'lamp\') ON CONFLICT DO NOTHING',array()),
		array('INSERT INTO q (pid,item) VALUES (8,\'rug\') ON CONFLICT (pid) DO NOTHING',array()),
		array('DELETE FROM q WHERE qty IS NULL OR pid = 99',array()),
		array('DROP INDEX q_pid',array()),
		array('DROP INDEX IF EXISTS q_pid',array()),
		array('CREATE TABLE IF NOT EXISTS q (z)',array()),
		array('CREATE TABLE s (k TEXT PRIMARY KEY, v, UNIQUE (v, k), CHECK (length(k) < 5))',array()),
		array('INSERT INTO s VALUES (\'a\',1),(\'b\',1),(NULL,2),(NULL,2)',array()),
		array('INSERT INTO s VALUES (\'toolong\',1)',array()),
		array('INSERT OR IGNORE INTO s VALUES (\'a\',5),(\'c\',6),(\'toolong\',7)',array()),
		array('INSERT INTO s VALUES (\'d\',1),(\'a\',9),(\'e\',1)',array()),
		array('UPDATE OR REPLACE s SET k = \'a\' WHERE k = \'b\'',array()),
		array('CREATE TABLE seq (id INTEGER PRIMARY KEY AUTOINCREMENT, v TEXT)',array()),
		array('INSERT INTO seq (v) VALUES (\'a\'),(\'b\')',array()),
		array('INSERT INTO seq (id,v) VALUES (50,\'c\')',array()),
		array('DELETE FROM seq WHERE id >= 2',array()),
		array('INSERT INTO seq (v) VALUES (\'d\')',array()),
		array('PRAGMA user_version = 42',array()),
		array('DROP TABLE q',array()),
		array('DROP TABLE IF EXISTS q',array()),
		array('DELETE FROM s',array())
	);
	$checks = array('SELECT * FROM p ORDER BY id','SELECT * FROM q ORDER BY item, pid','SELECT * FROM s ORDER BY k, v','SELECT * FROM seq ORDER BY id','SELECT * FROM sqlite_sequence','SELECT type, name, tbl_name, sql FROM sqlite_master ORDER BY name','PRAGMA table_info(q)','PRAGMA index_list(q)','PRAGMA index_list(s)','PRAGMA user_version','SELECT last_insert_rowid()');
	foreach($writes as list($sql,$parameters)){
		mirror($ours,$native,$sql,$parameters);
		foreach($checks as $check){
			mirror($ours,$native,$check);
		}
	}
	same(array('ok'),$ours->query('PRAGMA integrity_check')->column());
	$ours->close();
	$native->close();
	$verify = native($ours->getPath());
	same('ok',$verify->querySingle('PRAGMA integrity_check'));
	$verify->close();
});

test('sqlite : keeps files interchangeable with native SQLite under random workloads',function() : void {
	$value = static function() : mixed {
		return match(mt_rand(0,9)){
			0 => null,
			1 => mt_rand(-5,5),
			2 => mt_rand(-100000,100000) * 1000003,
			3 => mt_rand(-1000,1000) / 8,
			4 => str_repeat(chr(mt_rand(97,122)),mt_rand(0,30)),
			5 => strval(mt_rand(0,200)),
			6 => str_repeat('é'.chr(mt_rand(65,90)),mt_rand(0,3000)),
			7 => new Blob(implode(array_map(static fn() : string => chr(mt_rand(0,255)),range(0,mt_rand(0,40))))),
			8 => new Blob(str_repeat(chr(mt_rand(0,255)),mt_rand(0,9000))),
			9 => mt_rand(0,50).'.5'
		};
	};
	foreach(array(array(512,1100,7),array(4096,1600,21),array(65536,900,5)) as list($pageSize,$steps,$seed)){
		mt_srand($seed);
		$native = native(scratch('fuzz-native-'.$pageSize));
		$native->exec('PRAGMA page_size = '.$pageSize);
		$native->exec('PRAGMA synchronous = OFF');
		$ours = new SQLite('sqlite:'.scratch('fuzz-'.$pageSize).'?page_size='.$pageSize.'&synchronous=off');
		foreach(array('CREATE TABLE f (id INTEGER PRIMARY KEY, k BIGINT UNIQUE, a TEXT, b REAL, c BLOB, d NUMERIC NOT NULL DEFAULT 7)','CREATE INDEX f_ab ON f (a,b)','CREATE TABLE g (x, y TEXT, PRIMARY KEY (x,y))','CREATE INDEX g_y ON g (y)') as $sql){
			mirror($ours,$native,$sql);
		}
		$transaction = false;
		for($step = 0;$step < $steps;$step++){
			$operation = mt_rand(0,99);
			if($operation < 3 and $transaction === false){
				mirror($ours,$native,'BEGIN',array(),false);
				$transaction = true;
			} else if($operation < 6 and $transaction){
				mirror($ours,$native,mt_rand(0,3) ? 'COMMIT' : 'ROLLBACK',array(),false);
				$transaction = false;
			} else if($operation < 45){
				$mode = array('INSERT','INSERT OR IGNORE','INSERT OR REPLACE','INSERT')[mt_rand(0,3)];
				if(mt_rand(0,2)){
					mirror($ours,$native,$mode.' INTO f (k,a,b,c) VALUES (?,?,?,?)',array(mt_rand(0,400),$value(),$value(),$value()));
				} else {
					mirror($ours,$native,$mode.' INTO f (id,k,a,b,c,d) VALUES (?,?,?,?,?,?)',array(mt_rand(1,600),mt_rand(0,400),$value(),$value(),$value(),$value()));
				}
			} else if($operation < 55){
				mirror($ours,$native,'INSERT INTO f (k,a,b) VALUES (?,?,?) ON CONFLICT(k) DO UPDATE SET a = excluded.a || \'!\', b = f.b + 1',array(mt_rand(0,400),$value(),$value()));
			} else if($operation < 68){
				$from = mt_rand(1,600);
				mirror($ours,$native,'UPDATE '.(mt_rand(0,3) ? strval(null) : 'OR REPLACE ').'f SET a = ?, c = ?, k = k + ? WHERE id BETWEEN ? AND ?',array($value(),$value(),mt_rand(-2,2),$from,$from + mt_rand(0,5)));
			} else if($operation < 78){
				$from = mt_rand(1,600);
				mirror($ours,$native,'DELETE FROM f WHERE id BETWEEN ? AND ?',array($from,$from + mt_rand(0,20)));
			} else if($operation < 80){
				mirror($ours,$native,'DELETE FROM f WHERE k = ?',array(mt_rand(0,400)));
			} else if($operation < 88){
				mirror($ours,$native,array('INSERT','INSERT OR IGNORE','INSERT OR REPLACE')[mt_rand(0,2)].' INTO g (x,y) VALUES (?,?)',array($value(),mt_rand(0,3) ? strval(mt_rand(0,30)) : null));
			} else if($operation < 91){
				mirror($ours,$native,'DELETE FROM g WHERE y = ?',array(strval(mt_rand(0,30))));
			} else if($operation < 93){
				mirror($ours,$native,'UPDATE g SET y = y || \'z\' WHERE x IS NULL OR y < ?',array(strval(mt_rand(0,30))));
			} else if($operation < 96){
				mirror($ours,$native,'SELECT id,k,hex(a) a,b,hex(c) c,d FROM f WHERE k = ?',array(mt_rand(0,400)));
			} else if($operation < 98){
				mirror($ours,$native,'SELECT count(*) n, sum(k) s, hex(min(a)) lo, max(b) hi, total(d) t FROM f');
			} else {
				mirror($ours,$native,'SELECT hex(a) a,b,count(*) n FROM f WHERE a = ? GROUP BY f.a,b ORDER BY b',array($value()));
			}
			if($step % 200 === 199 or $step === $steps - 1){
				mirror($ours,$native,'SELECT id,k,hex(a) a,b,hex(c) c,d,typeof(a) ta,typeof(b) tb,typeof(d) td FROM f ORDER BY id');
				mirror($ours,$native,'SELECT typeof(x) t,hex(x) x,y FROM g ORDER BY typeof(x),x,y');
				mirror($ours,$native,'SELECT hex(a) a,b,id FROM f ORDER BY f.a,b,id');
			}
		}
		if($transaction){
			mirror($ours,$native,'COMMIT',array(),false);
		}
		same(array('ok'),$ours->query('PRAGMA integrity_check')->column());
		$expected = $ours->query('SELECT id,k,hex(a) a,b,hex(c) c,d FROM f ORDER BY id')->all();
		$ours->close();
		$native->close();
		$verify = native($ours->getPath());
		same('ok',$verify->querySingle('PRAGMA integrity_check'));
		same(normalize($expected),normalize(reference($verify,'SELECT id,k,hex(a) a,b,hex(c) c,d FROM f ORDER BY id')));
		$verify->close();
		$foreign = new SQLite('sqlite:'.scratch('fuzz-native-'.$pageSize,false));
		same(normalize($expected),normalize($foreign->query('SELECT id,k,hex(a) a,b,hex(c) c,d FROM f ORDER BY id')->all()));
		same(array('ok'),$foreign->query('PRAGMA integrity_check')->column());
		$foreign->query('DELETE FROM f WHERE id % 2 = 0');
		$foreign->query('INSERT INTO g (x,y) VALUES (?,?)',array('written by','asyncio'));
		$foreign->query('UPDATE f SET a = ? WHERE id % 3 = 0',array(str_repeat('long',2000)));
		$count = $foreign->query('SELECT count(*) FROM f')->value();
		$foreign->close();
		$verify = native($foreign->getPath());
		same('ok',$verify->querySingle('PRAGMA integrity_check'));
		same($count,$verify->querySingle('SELECT count(*) FROM f'));
		$verify->close();
	}
});

?>