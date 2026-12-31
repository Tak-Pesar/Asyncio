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
	same(array('1.0','0.1','1.0e+20','1.5e-07','123456789012345.0','1000000000000000.0','10000000000000000.0','1.0e+17','-2.5','0.0001','1.0e-05','0.0','0.30000000000000004','0.33333333333333332','49.47','4.35','1.0e+23','2.9999999999999908e-310','4.9406564584124654e-324','1.7976931348623157e+308','999999999999999.88','-749016.97500804602','0.79513588607296004','2333333333333333.5'),array_map(Record::text(...),array(1.0,0.1,1e20,1.5e-7,123456789012345.0,1e15,1e16,1e17,-2.5,0.0001,0.00001,0.0,0.1 + 0.2,1 / 3,49.47,4.35,1e23,3.0e-310,PHP_FLOAT_MIN * PHP_FLOAT_EPSILON,PHP_FLOAT_MAX,999999999999999.9,-749016.975008046,0.79513588607296,7.0e15 / 3)));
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
		'SELECT 1.0, 1e20, 1.5e-7, 123456789012345.0 || \'\', 0.1 + 0.2 || \'\', 1e14 || \'\', 100000.0 || \'\', 1.0e-5 || \'\', 1.0e-4 || \'\', 2.5 || \'\', -1.25e-9 || \'\', 1234567.875 || \'\', 49.47 || \'\', 1e17 || \'\'',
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
	$reals = array('1e15'=>'1000000000000000.0','1e16'=>'10000000000000000.0','0.1 + 0.2'=>'0.30000000000000004','1.0 / 3'=>'0.33333333333333332','3.0e-310'=>'2.9999999999999908e-310','1.7976931348623157e308'=>'1.7976931348623157e+308','-749016.975008046'=>'-749016.97500804602','999999999999999.9'=>'999999999999999.88','7.0e15 / 3'=>'2333333333333333.5');
	$sql = 'SELECT '.implode(', ',array_map(static fn(string $real) : string => 'CAST('.$real.' AS TEXT)',array_keys($reals)));
	same(array_values($reals),array_values($ours->query($sql)->first()));
	if(\SQLite3::version()['versionNumber'] >= 3053000){
		mirror($ours,$native,$sql);
		mt_srand(53);
		for($i = 0;$i < 300;$i++){
			mirror($ours,$native,'SELECT CAST(? AS TEXT), ? || \'\', CAST(? AS TEXT), CAST(? AS TEXT)',array(mt_rand(1,PHP_INT_MAX) / mt_rand(1,PHP_INT_MAX) * 10 ** mt_rand(-280,280),mt_rand(-1000000,1000000) / mt_rand(1,1000),floatval(mt_rand(1,99999).'e'.mt_rand(-320,300)),mt_rand() / mt_getrandmax()));
		}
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

test('sqlite : extends databases created by native SQLite and refuses what it can not keep consistent',function() : void {
	$path = scratch('foreign');
	$native = native($path);
	$native->exec('CREATE TABLE users (id INTEGER PRIMARY KEY AUTOINCREMENT, email TEXT NOT NULL UNIQUE, name TEXT, balance REAL DEFAULT 0, created DEFAULT CURRENT_TIMESTAMP)');
	$native->exec('CREATE INDEX users_name ON users (name, balance)');
	$native->exec('CREATE TABLE logs (user INT REFERENCES users (id), line TEXT)');
	$native->exec('BEGIN');
	for($i = 1;$i <= 5000;$i++){
		reference($native,'INSERT INTO users (email,name,balance) VALUES (?,?,?)',array('user'.$i.'@example.com','name'.($i % 97),$i / 4));
		$i <= 100 and reference($native,'INSERT INTO logs VALUES (?,?),(?,?)',array($i,'first',$i,'second'));
	}
	$native->exec('COMMIT');
	$native->close();
	$ours = new SQLite('sqlite:'.$path);
	same(5000,$ours->query('SELECT count(*) FROM users')->value());
	same(array('id'=>4321,'name'=>'name53','balance'=>1080.25),$ours->query('SELECT id,name,balance FROM users WHERE email = ?',array('user4321@example.com'))->first());
	same(52,$ours->query('SELECT count(*) FROM users WHERE name = ?',array('name5'))->value());
	same(array(5,102,199),$ours->query('SELECT id FROM users WHERE name = ? AND balance < ? ORDER BY id',array('name5',50))->column());
	same(200,$ours->query('SELECT count(*) FROM users u JOIN logs l ON l.user = u.id')->value());
	$inserted = $ours->query('INSERT INTO users (email,name) VALUES (?,?)',array('new@example.com','fresh'));
	same(array(1,5001),array($inserted->affectedRows,$inserted->insertId));
	truthy(preg_match('~^\d{4}-\d\d-\d\d \d\d:\d\d:\d\d$~',$ours->query('SELECT created FROM users WHERE id = 5001')->value()) === 1);
	$error = throws(QueryError::class,fn() : object => $ours->query('INSERT INTO users (email) VALUES (?)',array('user7@example.com')),'UNIQUE constraint failed: users.email');
	same(array(19,'INSERT INTO users (email) VALUES (?)'),array($error->getCode(),$error->getQuery()));
	throws(QueryError::class,fn() : object => $ours->query('INSERT INTO users (name) VALUES (?)',array('nobody')),'NOT NULL constraint failed: users.email');
	same(52,$ours->query('UPDATE users SET balance = balance + 1 WHERE name = ?',array('name5'))->affectedRows);
	same(1000,$ours->query('DELETE FROM users WHERE id % 5 = 0')->affectedRows);
	$ours->query('ALTER TABLE users ADD COLUMN flags INT DEFAULT 3');
	same(3,$ours->query('SELECT flags FROM users WHERE id = 1')->value());
	$total = $ours->query('SELECT sum(balance) FROM users')->value();
	$ours->close();
	$native = native($path);
	same('ok',$native->querySingle('PRAGMA integrity_check'));
	same(array('n'=>4001,'s'=>$total,'f'=>3),$native->querySingle('SELECT count(*) n, sum(balance) s, max(flags) f FROM users',true));
	same(5001,$native->querySingle('SELECT seq FROM sqlite_sequence WHERE name = \'users\''));
	$native->exec('INSERT INTO users (email) VALUES (\'native@example.com\')');
	same(5002,$native->lastInsertRowID());
	same(1,$native->querySingle('SELECT count(*) FROM users WHERE name = \'name5\' AND balance = 26.5'));
	$native->close();
	$path = scratch('wal');
	$native = native($path);
	$native->exec('PRAGMA journal_mode = WAL');
	$native->exec('CREATE TABLE w (a)');
	$native->exec('INSERT INTO w VALUES (1)');
	$native->close();
	$wal = new SQLite('sqlite:'.$path);
	same(1,$wal->query('SELECT a FROM w')->value());
	throws(UnsupportedError::class,fn() : object => $wal->query('INSERT INTO w VALUES (2)'),'write-ahead');
	same(1,$wal->query('SELECT count(*) FROM w')->value());
	$wal->close();
	$path = scratch('features');
	$native = native($path);
	foreach(array(
		'CREATE TABLE plain (a, b)',
		'CREATE TABLE keyed (k TEXT PRIMARY KEY, v) WITHOUT ROWID',
		'CREATE VIEW seen AS SELECT a FROM plain',
		'CREATE TABLE audited (a)',
		'CREATE TRIGGER audit AFTER INSERT ON audited BEGIN INSERT INTO plain VALUES (new.a, 1); END',
		'CREATE TABLE ordered (a, b)',
		'CREATE INDEX ordered_desc ON ordered (a DESC)',
		'CREATE TABLE cased (a TEXT COLLATE NOCASE)',
		'CREATE TABLE computed (a)',
		'CREATE INDEX computed_lower ON computed (lower(a))',
		'CREATE TABLE partial (a)',
		'CREATE INDEX partial_some ON partial (a) WHERE a > 1',
		'CREATE TABLE generated (a INT, b INT GENERATED ALWAYS AS (a * 2) STORED)',
		'INSERT INTO plain VALUES (1, 2)',
		'INSERT INTO audited VALUES (5)',
		'INSERT INTO ordered VALUES (1, 2), (3, 4)',
		'INSERT INTO keyed VALUES (\'k\', \'v\')'
	) as $sql){
		$native->exec($sql);
	}
	$native->close();
	$odd = new SQLite('sqlite:'.$path);
	same(2,$odd->query('SELECT count(*) FROM plain')->value());
	same(1,$odd->query('INSERT INTO plain VALUES (?,?)',array(3,4))->affectedRows);
	same(array(5),$odd->query('SELECT a FROM audited')->column());
	same(array(1,3),$odd->query('SELECT a FROM ordered ORDER BY a')->column());
	foreach(array('SELECT * FROM keyed','SELECT * FROM seen','SELECT * FROM cased','SELECT * FROM generated','INSERT INTO audited VALUES (6)','INSERT INTO ordered VALUES (5, 6)','DELETE FROM ordered','INSERT INTO computed VALUES (\'x\')','UPDATE partial SET a = 1','VACUUM','CREATE VIEW other AS SELECT 1','CREATE TABLE fresh (a) WITHOUT ROWID','CREATE TABLE fresh (a TEXT COLLATE NOCASE)','CREATE INDEX fresh ON plain (a DESC)','SELECT a FROM plain UNION SELECT b FROM plain','SELECT (SELECT 1)','SELECT a FROM plain WHERE a IN (SELECT b FROM plain)','SELECT a COLLATE NOCASE FROM plain','PRAGMA foreign_keys = ON','ATTACH \'x.db\' AS x','INSERT INTO plain VALUES (1, 2) RETURNING a','SELECT row_number() OVER () FROM plain','SELECT julianday(\'now\')') as $sql){
		throws(UnsupportedError::class,fn() : object => $odd->query($sql));
	}
	same(array(array('journal_mode'=>'delete')),$odd->query('PRAGMA journal_mode = WAL')->all());
	same(0,$odd->query('PRAGMA foreign_keys')->value());
	$odd->close();
	$native = native($path);
	same('ok',$native->querySingle('PRAGMA integrity_check'));
	same(array(3,1,2),array($native->querySingle('SELECT count(*) FROM plain'),$native->querySingle('SELECT count(*) FROM audited'),$native->querySingle('SELECT count(*) FROM ordered')));
	$native->close();
	$path = scratch('utf16');
	$native = native($path);
	$native->exec('PRAGMA encoding = "UTF-16"');
	$native->exec('CREATE TABLE wide (a TEXT)');
	$native->close();
	$wide = new SQLite('sqlite:'.$path);
	throws(UnsupportedError::class,fn() : object => $wide->query('SELECT * FROM wide'),'UTF-8');
	$path = scratch('vacuum');
	$native = native($path);
	$native->exec('PRAGMA auto_vacuum = FULL');
	$native->exec('CREATE TABLE packed (a)');
	$native->exec('INSERT INTO packed VALUES (1)');
	$native->close();
	$packed = new SQLite('sqlite:'.$path);
	same(1,$packed->query('SELECT a FROM packed')->value());
	throws(UnsupportedError::class,fn() : object => $packed->query('INSERT INTO packed VALUES (2)'),'auto-vacuum');
	$packed->close();
	$path = scratch('garbage');
	file_put_contents($path,str_repeat('this is not a database',100));
	$garbage = new SQLite('sqlite:'.$path);
	same(26,throws(QueryError::class,fn() : object => $garbage->query('SELECT 1'),'file is not a database')->getCode());
	$readonly = new SQLite('sqlite:'.scratch('foreign',false).'?readonly=1');
	same(4002,$readonly->query('SELECT count(*) FROM users')->value());
	same(8,throws(QueryError::class,fn() : object => $readonly->query('DELETE FROM users'),'readonly')->getCode());
});

test('sqlite : reads the schema of a database that has no pages yet',function() : void {
	foreach(array(scratch('empty'),':memory:') as $path){
		$db = new SQLite('sqlite:'.$path);
		same(null,$db->query('SELECT name FROM sqlite_master WHERE type = \'table\' AND name = \'missing\'')->first());
		same(array(),$db->query('SELECT * FROM sqlite_schema')->all());
		same(0,$db->query('SELECT COUNT(*) FROM sqlite_master')->value());
		same(array(),$db->query('PRAGMA table_info(missing)')->all());
		same('ok',$db->query('PRAGMA integrity_check')->value());
		$db->query('CREATE TABLE IF NOT EXISTS first (id BIGINT NOT NULL DEFAULT 0)');
		same('first',$db->query('SELECT name FROM sqlite_master WHERE type = \'table\' AND name = \'first\'')->value());
		$db->close();
	}
	touch(scratch('blank'));
	$db = new SQLite('sqlite:'.scratch('blank',false));
	$transaction = $db->begin();
	same(0,$transaction->query('SELECT COUNT(*) FROM sqlite_master')->value());
	$transaction->rollback();
	$db->close();
	if(class_exists(\SQLite3::class)){
		$native = native(scratch('empty',false));
		same('ok',$native->querySingle('PRAGMA integrity_check'));
		same('first',$native->querySingle('SELECT name FROM sqlite_master'));
		$native->close();
	}
});

test('sqlite : commits , rolls back and nests transactions atomically',function() : void {
	$path = scratch('transactions');
	$db = new SQLite('sqlite:'.$path);
	$db->query('CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT UNIQUE, n INT CHECK (n >= 0) DEFAULT 0)');
	$transaction = $db->begin();
	$transaction->execute('INSERT INTO t (v) VALUES (?)',array('committed'));
	truthy($db->inTransaction() and $db->isIdle() === false);
	$transaction->commit();
	truthy($db->inTransaction() === false and $db->isIdle());
	$transaction = $db->begin('SERIALIZABLE');
	$transaction->execute('INSERT INTO t (v) VALUES (?)',array('discarded'));
	same(2,$transaction->query('SELECT count(*) FROM t')->value());
	$transaction->rollback();
	same(array('committed'),$db->query('SELECT v FROM t')->column());
	$transaction = $db->begin();
	$transaction->execute('INSERT INTO t (v) VALUES (?)',array('outer'));
	$inner = $transaction->begin();
	$inner->execute('INSERT INTO t (v) VALUES (?)',array('inner'));
	$deepest = $inner->begin();
	$deepest->execute('DELETE FROM t');
	same(0,$deepest->query('SELECT count(*) FROM t')->value());
	$deepest->rollback();
	same(3,$inner->query('SELECT count(*) FROM t')->value());
	$inner->rollback();
	$kept = $transaction->begin();
	$kept->execute('INSERT INTO t (v) VALUES (?)',array('kept'));
	$kept->commit();
	$transaction->commit();
	same(array('committed','kept','outer'),$db->query('SELECT v FROM t ORDER BY v')->column());
	throws(\RuntimeException::class,fn() : mixed => $db->transaction(function(Transaction $transaction) : void {
		$transaction->execute('DELETE FROM t');
		throw new \RuntimeException('abort');
	}));
	same(3,$db->query('SELECT count(*) FROM t')->value());
	same('done',$db->transaction(function(Transaction $transaction) : string {
		$transaction->execute('UPDATE t SET n = n + 5');
		return 'done';
	}));
	same(15,$db->query('SELECT sum(n) FROM t')->value());
	same(19,throws(QueryError::class,fn() : object => $db->query('INSERT INTO t (v) VALUES (?),(?),(?)',array('x','y','x')),'UNIQUE constraint failed: t.v')->getCode());
	same(3,$db->query('SELECT count(*) FROM t')->value());
	throws(QueryError::class,fn() : object => $db->query('UPDATE t SET n = n - 6'),'CHECK constraint failed');
	same(15,$db->query('SELECT sum(n) FROM t')->value());
	throws(QueryError::class,fn() : object => $db->query('UPDATE t SET v = ?',array('same')),'UNIQUE constraint failed');
	same(3,$db->query('SELECT count(DISTINCT v) FROM t')->value());
	$transaction = $db->begin();
	$transaction->execute('INSERT INTO t (v) VALUES (?)',array('before'));
	throws(QueryError::class,fn() : object => $transaction->execute('INSERT INTO t (v) VALUES (?),(?)',array('after','before')));
	$transaction->execute('CREATE TABLE u (a)');
	$transaction->execute('INSERT INTO u VALUES (1)');
	same(array(1),$transaction->query('SELECT a FROM u')->column());
	$transaction->commit();
	same(array('before'),$db->query('SELECT v FROM t WHERE id > 3')->column());
	$transaction = $db->begin();
	$transaction->execute('DROP TABLE u');
	$transaction->execute('CREATE TABLE w (a)');
	$transaction->execute('ALTER TABLE t ADD COLUMN extra TEXT');
	$transaction->execute('CREATE INDEX t_n ON t (n)');
	$transaction->rollback();
	same(array('t','u'),$db->query('SELECT name FROM sqlite_master WHERE type = ? ORDER BY name',array('table'))->column());
	same(array('id','v','n'),array_column($db->query('PRAGMA table_info(t)')->all(),'name'));
	throws(QueryError::class,fn() : object => $db->query('SELECT * FROM w'),'no such table: w');
	throws(QueryError::class,fn() : object => $db->query('COMMIT'),'no transaction is active');
	$db->query('BEGIN IMMEDIATE');
	throws(QueryError::class,fn() : object => $db->query('BEGIN'),'within a transaction');
	$db->query('SAVEPOINT one');
	$db->query('INSERT INTO t (v) VALUES (\'s1\')');
	$db->query('SAVEPOINT two');
	$db->query('INSERT INTO t (v) VALUES (\'s2\')');
	$db->query('ROLLBACK TO one');
	throws(QueryError::class,fn() : object => $db->query('RELEASE two'),'no such savepoint');
	$db->query('INSERT INTO t (v) VALUES (\'s3\')');
	$db->query('RELEASE one');
	$db->query('END');
	same(array('before','s3'),$db->query('SELECT v FROM t WHERE id > 3 ORDER BY v')->column());
	$db->query('SAVEPOINT alone');
	$db->query('DELETE FROM t');
	truthy($db->inTransaction());
	$db->query('ROLLBACK TO alone');
	$db->query('RELEASE alone');
	truthy($db->inTransaction() === false);
	same(5,$db->query('SELECT count(*) FROM t')->value());
	$abandoned = $db->begin();
	$abandoned->execute('DELETE FROM t');
	$db->close();
	$db = new SQLite('sqlite:'.$path);
	same(5,$db->query('SELECT count(*) FROM t')->value());
	$db->close();
	$native = native($path);
	same('ok',$native->querySingle('PRAGMA integrity_check'));
	$native->close();
});

test('sqlite : rolls back hot journals left by crashed writers',function() : void {
	$path = scratch('journal');
	$db = new SQLite('sqlite:'.$path.'?page_size=1024');
	$db->query('CREATE TABLE j (id INTEGER PRIMARY KEY, v TEXT)');
	$db->transaction(function(Transaction $transaction) : void {
		for($i = 0;$i < 500;$i++){
			$transaction->execute('INSERT INTO j (v) VALUES (?)',array(str_repeat(chr(97 + $i % 26),$i % 90)));
		}
	});
	$summary = $db->query('SELECT count(*) n, sum(length(v)) s FROM j')->first();
	$db->close();
	$before = file_get_contents($path);
	$db = new SQLite('sqlite:'.$path);
	$db->query('UPDATE j SET v = v || ?',array(str_repeat(chr(33),50)));
	$db->query('DELETE FROM j WHERE id > 400');
	$db->query('INSERT INTO j (v) VALUES (?)',array(str_repeat('grow',5000)));
	$db->close();
	$after = file_get_contents($path);
	truthy(strlen($after) > strlen($before) and is_file($path.'-journal') === false);
	$nonce = 0x1234abcd;
	$records = strval(null);
	$count = 0;
	foreach(str_split($before,1024) as $index => $page){
		if(substr($after,$index * 1024,1024) !== $page){
			$sum = $nonce;
			for($i = 1024 - 200;$i > 0;$i -= 200){
				$sum += ord($page[$i]);
			}
			$records .= pack('N',$index + 1).$page.pack('N',$sum & 0xffffffff);
			$count++;
		}
	}
	$journal = str_pad(hex2bin('d9d505f920a163d7').pack('N5',$count,$nonce,strlen($before) >> 10,512,1024),512,chr(0)).$records;
	$copy = scratch('journal-copy');
	copy($path,$copy);
	file_put_contents($path.'-journal',$journal);
	file_put_contents($copy.'-journal',$journal);
	$native = native($path);
	same($summary,$native->querySingle('SELECT count(*) n, sum(length(v)) s FROM j',true));
	same('ok',$native->querySingle('PRAGMA integrity_check'));
	$native->close();
	truthy(file_get_contents($path) === $before);
	$db = new SQLite('sqlite:'.$copy);
	same($summary,$db->query('SELECT count(*) n, sum(length(v)) s FROM j')->first());
	same(array('ok'),$db->query('PRAGMA integrity_check')->column());
	$db->close();
	truthy(file_get_contents($copy) === $before and is_file($copy.'-journal') === false);
	$spawn = static function(string $code) : array {
		$process = proc_open(array(PHP_BINARY,'-d','display_errors=stderr',...((extension_loaded('swoole') and getenv('ASYNCIO_SWOOLE')) ? array('-d','extension='.getenv('ASYNCIO_SWOOLE')) : array()),'-r',$code),array(array('pipe','r'),array('pipe','w'),array('file',DIRECTORY_SEPARATOR === chr(92) ? 'NUL' : '/dev/null','w')),$pipes);
		is_resource($process) || skip('Child processes can not be started here');
		stream_set_blocking($pipes[1],false);
		return array($process,$pipes);
	};
	$kill = static function(array $child) : void {
		proc_terminate($child[0],9);
		array_map(fclose(...),$child[1]);
		proc_close($child[0]);
	};
	$child = $spawn('$db = new SQLite3('.var_export($path,true).'); $db->exec("PRAGMA cache_size = 5"); $db->exec("BEGIN"); $db->exec("DELETE FROM j WHERE id < 300"); for($i = 0;$i < 4000;$i++){ $db->exec("INSERT INTO j (v) VALUES (\'".str_repeat("crash",40)."\')"); } echo "ready"; sleep(60);');
	for($i = 0;$i < 500 and fread($child[1][1],5) !== 'ready';$i++){
		delay(0.02);
	}
	$kill($child);
	truthy(is_file($path.'-journal') and filesize($path) > strlen($before));
	$db = new SQLite('sqlite:'.$path);
	same($summary,$db->query('SELECT count(*) n, sum(length(v)) s FROM j')->first());
	same(array('ok'),$db->query('PRAGMA integrity_check')->column());
	$db->close();
	truthy(file_get_contents($path) === $before and is_file($path.'-journal') === false);
	$autoload = __DIR__.DIRECTORY_SEPARATOR.'bootstrap.php';
	$path = scratch('crash');
	$db = new SQLite('sqlite:'.$path.'?page_size=512');
	$db->query('CREATE TABLE c (id INTEGER PRIMARY KEY, batch INT, v TEXT)');
	$db->query('CREATE INDEX c_batch ON c (batch, v)');
	$db->query('CREATE TABLE progress (batches INT)');
	$db->query('INSERT INTO progress VALUES (0)');
	$db->close();
	$code = 'require '.var_export($autoload,true).'; Tak\Asyncio\async(function() : void { $db = new Tak\Asyncio\Database\SQLite('.var_export('sqlite:'.$path,true).'); for($batch = $db->query("SELECT batches FROM progress")->value();;$batch++){ $db->transaction(function($transaction) use($batch) : void { for($i = 0;$i < 150;$i++){ $transaction->execute("INSERT INTO c (batch,v) VALUES (?,?)",array($batch,str_repeat(chr(97 + $i % 26),$i * 7 % 400))); } $transaction->execute("DELETE FROM c WHERE batch < ? AND id % 3 = 0",array($batch - 2)); $transaction->execute("UPDATE progress SET batches = batches + 1"); }); } }); Tak\Asyncio\Loop::run();';
	$hot = 0;
	$patience = 1;
	$pending = static function() use($path) : bool {
		clearstatcache(true,$path.'-journal');
		return (is_file($path.'-journal') and bin2hex(strval(file_get_contents($path.'-journal',false,null,0,8))) === 'd9d505f920a163d7');
	};
	for($round = 0;$round < 10;$round++){
		$child = $spawn($code);
		delay((0.12 + mt_rand(0,200) / 1000) * $patience);
		$kill($child);
		$hot += intval($pending());
		if($round % 2 === 0){
			$native = native($path);
			same('ok',$native->querySingle('PRAGMA integrity_check'));
			$state = $native->querySingle('SELECT (SELECT batches FROM progress) b, (SELECT count(DISTINCT batch) FROM c) d, (SELECT count(*) FROM c WHERE batch >= (SELECT batches FROM progress)) late',true);
			$native->close();
		} else {
			$db = new SQLite('sqlite:'.$path);
			same(array('ok'),$db->query('PRAGMA integrity_check')->column());
			$state = array('b'=>$db->query('SELECT batches FROM progress')->value(),'d'=>$db->query('SELECT count(DISTINCT batch) FROM c')->value(),'late'=>$db->query('SELECT count(*) FROM c WHERE batch >= ?',array($db->query('SELECT batches FROM progress')->value()))->value());
			$db->close();
		}
		same(array($state['b'],0),array($state['d'],$state['late']));
		truthy($pending() === false);
		$patience = $state['b'] > 0 ? 1 : min(16,$patience * 2);
	}
	truthy($state['b'] > 0);
	file_put_contents($path.'-journal',str_repeat(chr(0),4096));
	$db = new SQLite('sqlite:'.$path);
	same(array('ok'),$db->query('PRAGMA integrity_check')->column());
	same($state['b'],$db->query('SELECT batches FROM progress')->value());
	truthy(is_file($path.'-journal') and $pending() === false);
	$db->query('UPDATE progress SET batches = batches + 1');
	clearstatcache(true,$path.'-journal');
	truthy(is_file($path.'-journal') === false);
	same($state['b'] + 1,$db->query('SELECT batches FROM progress')->value());
	$db->close();
});

test('sqlite : waits for file locks and long scans without blocking the loop',function() : void {
	$path = scratch('locks');
	$writer = new SQLite('sqlite:'.$path.'?synchronous=off');
	$reader = new SQLite('sqlite:'.$path.'?busy_timeout=150');
	$patient = new SQLite('sqlite:'.$path.'?busy_timeout=5000');
	$writer->query('CREATE TABLE l (id INTEGER PRIMARY KEY, v TEXT)');
	$transaction = $writer->begin('SERIALIZABLE');
	$transaction->execute('INSERT INTO l (v) VALUES (?)',array('held'));
	$ticks = 0;
	$ticker = async(function() use(&$ticks) : void {
		for($i = 0;$i < 40;$i++){
			delay(0.01);
			$ticks++;
		}
	});
	$started = microtime(true);
	same(5,throws(QueryError::class,fn() : object => $reader->query('SELECT count(*) FROM l'),'database is locked')->getCode());
	$waited = microtime(true) - $started;
	truthy($waited >= 0.14 and $waited < 1 and $ticks >= 8);
	$pending = async(fn() : int => $patient->query('INSERT INTO l (v) VALUES (?)',array('waited'))->insertId);
	delay(0.1);
	truthy($pending->isComplete() === false);
	$transaction->commit();
	same(2,$pending->await());
	same(2,$reader->query('SELECT count(*) FROM l')->value());
	$ticker->await();
	$first = $reader->begin();
	same(2,$first->query('SELECT count(*) FROM l')->value());
	same(2,$patient->query('SELECT count(*) FROM l')->value());
	$impatient = new SQLite('sqlite:'.$path.'?busy_timeout=60');
	throws(QueryError::class,fn() : object => $impatient->query('DELETE FROM l'),'database is locked');
	$first->commit();
	same(2,$impatient->query('DELETE FROM l')->affectedRows);
	$writer->transaction(function(Transaction $transaction) : void {
		$statement = $transaction->prepare('INSERT INTO l (v) VALUES (?)');
		for($i = 0;$i < 20000;$i++){
			$statement->execute(array('value '.$i));
		}
	});
	$ticks = 0;
	$running = true;
	$ticker = async(function() use(&$ticks,&$running) : void {
		while($running){
			delay(0.001);
			$ticks++;
		}
	});
	same(200,$writer->query('SELECT count(*) FROM l WHERE v LIKE ?',array('%99'))->value());
	truthy($ticks >= 3);
	$started = microtime(true);
	throws(CancelledError::class,fn() : object => $writer->query('SELECT count(*) FROM l a, l b WHERE a.v < b.v',array(),new TimeoutCancellation(0.1)));
	truthy(microtime(true) - $started < 2);
	same(20000,$writer->query('SELECT count(*) FROM l')->value());
	truthy($writer->ping());
	$running = false;
	$ticker->await();
	foreach(array($writer,$reader,$patient,$impatient) as $connection){
		$connection->close();
	}
});

test('sqlite : stores large tables and values with bounded memory',function() : void {
	$path = scratch('large');
	$db = new SQLite('sqlite:'.$path.'?synchronous=off');
	$db->query('CREATE TABLE big (id INTEGER PRIMARY KEY, k TEXT UNIQUE, v TEXT)');
	$db->transaction(function(Transaction $transaction) : void {
		$statement = $transaction->prepare('INSERT INTO big (k,v) VALUES (:k,:v)');
		for($i = 0;$i < 30000;$i++){
			$statement->execute(array('k'=>'key'.($i * 7919 % 30000),'v'=>str_repeat('v',$i % 50)));
		}
	});
	same(array('n'=>30000,'s'=>735000),$db->query('SELECT count(*) n, sum(length(v)) s FROM big')->first());
	same(array('id'=>1001,'v'=>str_repeat('v',0)),$db->query('SELECT id,v FROM big WHERE k = ?',array('key'.(1000 * 7919 % 30000)))->first());
	$count = 0;
	$used = memory(function() use($db,&$count) : void {
		foreach($db->stream('SELECT id,k,v FROM big') as $row){
			$count++;
		}
	});
	truthy($count === 30000 and $used < 12 << 20,'Streaming used '.$used.' bytes');
	$cursor = $db->stream('SELECT id FROM big ORDER BY id');
	same(array('id'=>1),$cursor->fetch());
	$cursor->close();
	$text = str_repeat('0123456789abcdef',320000);
	$blob = random_bytes(3 << 20);
	$db->query('INSERT INTO big (k,v) VALUES (?,?),(?,?)',array('text',$text,'blob',new Blob($blob)));
	truthy($db->query('SELECT v FROM big WHERE k = ?',array('text'))->value() === $text);
	truthy($db->query('SELECT v FROM big WHERE k = ?',array('blob'))->value() === $blob);
	same(array('text','blob',5120000,3145728),array_values($db->query('SELECT typeof(a.v), typeof(b.v), length(a.v), length(b.v) FROM big a, big b WHERE a.k = ? AND b.k = ?',array('text','blob'))->first()));
	$pages = $db->query('PRAGMA page_count')->value();
	$db->query('UPDATE big SET v = ? WHERE k = ?',array('small','text'));
	$db->query('DELETE FROM big WHERE k = ?',array('blob'));
	truthy($db->query('PRAGMA freelist_count')->value() > 1900);
	$db->query('INSERT INTO big (k,v) VALUES (?,?)',array('again',$text));
	same($pages,$db->query('PRAGMA page_count')->value());
	same(array('ok'),$db->query('PRAGMA integrity_check')->column());
	$db->close();
	$native = native($path);
	same('ok',$native->querySingle('PRAGMA integrity_check'));
	same(array('n'=>30002,'h'=>md5($text)),array('n'=>$native->querySingle('SELECT count(*) FROM big'),'h'=>md5($native->querySingle('SELECT v FROM big WHERE k = \'again\''))));
	$native->close();
});

test('sqlite : serves prepared statements , named parameters , pools and in-memory databases',function() : void {
	$memory = new SQLite('sqlite::memory:');
	$memory->query('CREATE TABLE m (id INTEGER PRIMARY KEY, a, b TEXT, c REAL, d BLOB)');
	truthy($memory->isMemory());
	$statement = $memory->prepare('INSERT INTO m (a,b,c,d) VALUES (:a,:b,:c,:d)');
	same(1,$statement->execute(array('a'=>true,'b'=>'text','c'=>3,'d'=>new Blob(chr(0).chr(255))))->insertId);
	same(2,$statement->execute(array(':a'=>null,':b'=>12.5,':c'=>'7.25',':d'=>'plain'))->insertId);
	same(3,$statement->execute(array('a'=>new \DateTimeImmutable('2024-02-29 12:00:00'),'b'=>PHP_INT_MAX,'c'=>null,'d'=>1.0))->insertId);
	$statement->close();
	same(array(
		array('id'=>1,'a'=>1,'b'=>'text','c'=>3.0,'d'=>chr(0).chr(255),'t'=>'integer text real blob'),
		array('id'=>2,'a'=>null,'b'=>'12.5','c'=>7.25,'d'=>'plain','t'=>'null text real text'),
		array('id'=>3,'a'=>'2024-02-29 12:00:00','b'=>'9223372036854775807','c'=>null,'d'=>1.0,'t'=>'text text null real')
	),$memory->query('SELECT *, typeof(a) || \' \' || typeof(b) || \' \' || typeof(c) || \' \' || typeof(d) AS t FROM m ORDER BY id')->all());
	same(array(2),$memory->execute('SELECT id FROM m WHERE b = ? AND c > ?',array(12.5,7))->column());
	same(array(1,3),$memory->query('SELECT id FROM m WHERE id IN (:first,:second) OR b = :first ORDER BY id',array('first'=>1,'second'=>3))->column());
	$chained = $memory->query('SELECT 1 AS a; INSERT INTO m (a) VALUES (\'chained\'); SELECT count(*) AS n FROM m');
	same(array(1,1,4),array($chained->value(),$chained->nextResult()->affectedRows,$chained->nextResult()->nextResult()->value('n')));
	throws(\InvalidArgumentException::class,fn() : object => $memory->query('SELECT ?',array(array(1))));
	throws(\InvalidArgumentException::class,fn() : object => $memory->query('SELECT :a',array('b'=>1)));
	throws(QueryError::class,fn() : object => $memory->prepare('SELEC broken'),'syntax error');
	$cursor = $memory->prepare('SELECT id FROM m WHERE id > ? ORDER BY id')->stream(array(1));
	same(array(array('id'=>2),array('id'=>3),array('id'=>4)),$cursor->all());
	truthy($memory->ping() and $memory->isAlive());
	$memory->close();
	truthy($memory->isClosed());
	$memory->connect();
	throws(QueryError::class,fn() : object => $memory->query('SELECT * FROM m'),'no such table');
	$path = scratch('pool');
	$pool = new Pool('sqlite:'.$path.'?busy_timeout=20000&synchronous=off',4);
	$pool->query('CREATE TABLE c (id INTEGER PRIMARY KEY, worker INT, n INT)');
	await(array_map(fn(int $worker) : object => async(function() use($pool,$worker) : void {
		for($i = 0;$i < 20;$i++){
			$pool->query('INSERT INTO c (worker,n) VALUES (?,?)',array($worker,$i));
			$i % 5 === 0 and $pool->transaction(fn(Transaction $transaction) : object => $transaction->execute('UPDATE c SET n = n + 100 WHERE worker = ? AND n = ?',array($worker,$i)));
		}
	}),range(1,8)));
	same(array('n'=>160,'w'=>8,'s'=>8 * (190 + 400)),$pool->query('SELECT count(*) n, count(DISTINCT worker) w, sum(n) s FROM c')->first());
	truthy($pool->getSize() >= 2 and $pool->getSize() <= 4);
	$pool->close();
	$connection = \Tak\Asyncio\Database\connect('sqlite:'.$path);
	truthy($connection instanceof SQLite and $connection->getPath() === $path);
	same(160,$connection->query('SELECT count(*) FROM c')->value());
	$connection->close();
	$native = native($path);
	same('ok',$native->querySingle('PRAGMA integrity_check'));
	$native->close();
});

?>