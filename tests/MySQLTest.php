<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Tests;

use Tak\Asyncio\TimeoutCancellation;

use Tak\Asyncio\DeferredCancellation;

use Tak\Asyncio\Database\MySQL;

use Tak\Asyncio\Database\Config;

use Tak\Asyncio\Database\Result;

use Tak\Asyncio\Database\Errors\QueryError;

use Tak\Asyncio\Database\Errors\ConnectionError;

use Tak\Asyncio\Database\Errors\AuthenticationError;

use Tak\Asyncio\Database\Errors\CancelledError;

use function Tak\Asyncio\async;

use function Tak\Asyncio\await;

use function Tak\Asyncio\delay;

function swap(string $dsn,array $parts) : string {
	$url = parse_url($dsn);
	$query = array();
	parse_str($url['query'] ?? strval(null),$query);
	$url = array_merge($url,$parts);
	$query = array_merge($query,$parts['options'] ?? array());
	$auth = isset($url['user']) ? rawurlencode($url['user']).(isset($url['pass']) ? chr(58).rawurlencode($url['pass']) : strval(null)).chr(64) : strval(null);
	return $url['scheme'].'://'.$auth.$url['host'].(isset($url['port']) ? chr(58).$url['port'] : strval(null)).($url['path'] ?? strval(null)).(empty($query) ? strval(null) : chr(63).http_build_query($query));
}

foreach(array('mysql','mariadb') as $server){
	test($server.' : authenticates with every supported plugin and rejects a wrong password',function() use($server) : void {
		$dsn = Suite::dsn($server);
		$db = new MySQL($dsn);
		same(1,$db->query('SELECT 1 AS one')->value());
		truthy($db->getThreadId() > 0);
		truthy(strlen($db->getServerVersion()) > 0);
		$db->close();
		truthy($db->isClosed());
		$again = new MySQL($dsn);
		same('asyncio',strtok($again->query('SELECT CURRENT_USER() AS user')->value(),chr(64)));
		$again->close();
		throws(AuthenticationError::class,fn() : Result => (new MySQL(swap($dsn,['pass'=>'wrong'])))->query('SELECT 1'),'Access denied');
		if($server === 'mysql'){
			$native = new MySQL(swap($dsn,['user'=>'asyncio_native']));
			same('asyncio_native',strtok($native->query('SELECT CURRENT_USER()')->value(),chr(64)));
			$native->close();
			$empty = new MySQL(swap($dsn,['user'=>'asyncio_empty','pass'=>strval(null)]));
			same('asyncio_empty',strtok($empty->query('SELECT CURRENT_USER()')->value(),chr(64)));
			$empty->close();
		}
	});

	test($server.' : connects over TLS',function() use($server) : void {
		$db = new MySQL(swap(Suite::dsn($server),['options'=>['tls'=>'1','verify'=>'0']]));
		try {
			$cipher = $db->query('SHOW STATUS LIKE \'Ssl_cipher\'')->first();
		} catch(ConnectionError $error){
			str_contains($error->getMessage(),'does not support TLS') ? skip('The server has no TLS support') : throw $error;
		}
		truthy(strlen($cipher['Value']) > 0);
		same(3,$db->query('SELECT CAST(? AS SIGNED) AS total',[3])->value());
		$fresh = new MySQL(swap(Suite::dsn($server),['options'=>['tls'=>'1','verify'=>'0']]));
		same('x',$fresh->query('SELECT ? AS v',['x'])->value());
		$fresh->close();
		$db->close();
	});

	test($server.' : connects over a unix socket',function() use($server) : void {
		$db = new MySQL(Suite::dsn($server));
		$path = strval($db->query('SELECT @@socket')->value());
		$db->close();
		if($path === strval(null) or @filetype($path) !== 'socket'){
			skip('The server socket is not on this machine');
		}
		$local = new MySQL(swap(Suite::dsn($server),['host'=>'localhost','options'=>['socket'=>$path]]));
		same(7,$local->query('SELECT ? + 4',[3])->value());
		same($path,$local->getConfig()->socket);
		$local->close();
	});

	test($server.' : decodes the text and binary protocols the same way',function() use($server) : void {
		$db = new MySQL(Suite::dsn($server));
		$db->query('DROP TABLE IF EXISTS asyncio_types');
		$db->query('CREATE TABLE asyncio_types (
			id INT AUTO_INCREMENT PRIMARY KEY,
			tiny TINYINT,utiny TINYINT UNSIGNED,small SMALLINT,medium MEDIUMINT,big BIGINT,ubig BIGINT UNSIGNED,
			real4 FLOAT,real8 DOUBLE,money DECIMAL(20,4),flag BOOLEAN,
			day DATE,moment DATETIME(6),stamp TIMESTAMP NULL,span TIME(3),yr YEAR,
			name VARCHAR(64),body MEDIUMTEXT,raw BLOB,doc JSON,choice ENUM(\'a\',\'b\'),nothing INT NULL
		) DEFAULT CHARSET=utf8mb4');
		$raw = random_bytes(300).chr(0).chr(255).chr(39).chr(92);
		$insert = $db->query('INSERT INTO asyncio_types (tiny,utiny,small,medium,big,ubig,real4,real8,money,flag,day,moment,stamp,span,yr,name,body,raw,doc,choice,nothing) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)',[
			-128,255,-32768,-8388608,PHP_INT_MIN,'18446744073709551615',1.5,-2.25e100,'1234567890123456.7891',true,
			'2024-02-29',new \DateTimeImmutable('2024-02-29 23:59:58.123456'),'2001-09-09 01:46:40','-12:34:56.789',2024,
			'سلام 🌍',str_repeat('x',70000),$raw,['a'=>[1,2,3]],'b',null
		]);
		same(1,$insert->affectedRows);
		same(1,$insert->insertId);
		$expected = array(
			'id'=>1,'tiny'=>-128,'utiny'=>255,'small'=>-32768,'medium'=>-8388608,'big'=>PHP_INT_MIN,'ubig'=>'18446744073709551615',
			'real4'=>1.5,'real8'=>-2.25e100,'money'=>'1234567890123456.7891','flag'=>1,
			'day'=>'2024-02-29','moment'=>'2024-02-29 23:59:58.123456','stamp'=>'2001-09-09 01:46:40','span'=>'-12:34:56.789','yr'=>2024,
			'name'=>'سلام 🌍','body'=>str_repeat('x',70000),'raw'=>$raw,'choice'=>'b','nothing'=>null
		);
		foreach(array('text'=>$db->query('SELECT * FROM asyncio_types'),'binary'=>$db->execute('SELECT * FROM asyncio_types')) as $protocol => $result){
			$row = $result->first();
			same(array(1,2,3),json_decode($row['doc'],true)['a'],$protocol.' json');
			unset($row['doc']);
			if($protocol === 'binary'){
				$row['span'] = substr($row['span'],0,13);
			}
			same($expected,$row,'The '.$protocol.' protocol decoded another row');
			same(22,count($result->columns));
		}
		same(array('n'=>null,'i'=>7,'f'=>0.5,'s'=>'x'),$db->query('SELECT NULL AS n,7 AS i,0.5E0 AS f,\'x\' AS s')->first());
		$db->query('DROP TABLE asyncio_types');
		$db->close();
	});

	test($server.' : prepares statements with positional and named parameters',function() use($server) : void {
		$db = new MySQL(Suite::dsn($server));
		$statement = $db->prepare('SELECT ? AS a,? AS b');
		same(array('a'=>1,'b'=>'two'),$statement->execute([1,'two'])->first());
		same(array('a'=>null,'b'=>2.5),$statement->execute([null,2.5])->first());
		throws(\InvalidArgumentException::class,fn() : Result => $statement->execute([1]),'expects 2 parameters');
		$statement->close();
		throws(\LogicException::class,fn() : Result => $statement->execute([1,2]));
		same(array('x'=>5,'y'=>'5:name','z'=>5),$db->query('SELECT :id AS x,CONCAT(:id,\':name\') AS y,:id AS z /* :skipped ? */',['id'=>5])->first());
		same('it\'s ? :not',$db->query('SELECT \'it\\\'s ? :not\' AS s')->value());
		throws(\InvalidArgumentException::class,fn() : Result => $db->query('SELECT :missing',['other'=>1]),'missing');
		throws(QueryError::class,fn() : object => $db->prepare('SELEC nothing'));
		for($i = 0;$i < 300;$i++){
			same($i,$db->query('SELECT ? + '.$i.' AS v',[0])->value());
		}
		same(1,$db->query('SELECT ? AS v',[1])->value());
		$db->close();
	});

	test($server.' : reports errors and keeps the connection usable',function() use($server) : void {
		$db = new MySQL(Suite::dsn($server));
		$error = throws(QueryError::class,fn() : Result => $db->query('SELEC 1'));
		same(1064,$error->getCode());
		same('42000',$error->state);
		same('SELEC 1',$error->query);
		$error = throws(QueryError::class,fn() : Result => $db->query('SELECT * FROM asyncio_missing_table WHERE id = ?',[1]));
		same(1146,$error->getCode());
		same('42S02',$error->getState());
		same(2,$db->query('SELECT 2')->value());
		$db->query('CREATE TEMPORARY TABLE asyncio_infile (line TEXT)');
		throws(QueryError::class,fn() : Result => $db->query('LOAD DATA LOCAL INFILE \'/etc/hostname\' INTO TABLE asyncio_infile'));
		same(3,$db->query('SELECT 3')->value());
		$db->close();
		throws(ConnectionError::class,fn() : Result => $db->query('SELECT 1'),'closed');
		throws(ConnectionError::class,fn() : Result => (new MySQL('mysql://root@127.0.0.1:1/x?connect_timeout=2'))->query('SELECT 1'));
	});

	test($server.' : returns multiple result sets',function() use($server) : void {
		$db = new MySQL(swap(Suite::dsn($server),['options'=>['multi_statements'=>'1']]));
		$result = $db->query('SELECT 1 AS a;SELECT 2 AS b UNION SELECT 3;DO 1');
		same(array(array('a'=>1)),$result->all());
		same(array(2,3),$result->nextResult()->column('b'));
		same(0,count($result->nextResult()->nextResult()));
		same(null,$result->nextResult()->nextResult()->nextResult());
		$db->query('DROP PROCEDURE IF EXISTS asyncio_proc');
		$db->query('CREATE PROCEDURE asyncio_proc(IN n INT) BEGIN SELECT n AS first;SELECT n * 2 AS second; END');
		$result = $db->query('CALL asyncio_proc(?)',[21]);
		same(21,$result->value());
		same(42,$result->nextResult()->value());
		$error = throws(QueryError::class,fn() : Result => $db->query('SELECT 1;SELEC 2;SELECT 3'));
		same(1064,$error->getCode());
		same(4,$db->query('SELECT 4')->value());
		$db->query('DROP PROCEDURE asyncio_proc');
		$db->close();
	});

	test($server.' : commits , rolls back and nests transactions',function() use($server) : void {
		$dsn = Suite::dsn($server);
		$db = new MySQL($dsn);
		$other = new MySQL($dsn);
		$db->query('DROP TABLE IF EXISTS asyncio_tx');
		$db->query('CREATE TABLE asyncio_tx (id INT PRIMARY KEY,v VARCHAR(16)) ENGINE=InnoDB');
		$transaction = $db->begin('READ COMMITTED');
		truthy($db->inTransaction());
		truthy($db->isIdle() === false);
		$transaction->query('INSERT INTO asyncio_tx VALUES (1,\'a\')');
		same(0,$other->query('SELECT COUNT(*) FROM asyncio_tx')->value());
		$inner = $transaction->begin();
		$inner->query('INSERT INTO asyncio_tx VALUES (?,?)',[2,'b']);
		same(2,$transaction->query('SELECT COUNT(*) FROM asyncio_tx')->value());
		$inner->rollback();
		$kept = $transaction->begin();
		$kept->execute('INSERT INTO asyncio_tx VALUES (3,\'c\')');
		$kept->commit();
		$transaction->commit();
		truthy($transaction->isActive() === false);
		truthy($db->inTransaction() === false);
		same(array(1,3),$other->query('SELECT id FROM asyncio_tx ORDER BY id')->column('id'));
		throws(\LogicException::class,fn() : Result => $transaction->query('SELECT 1'));
		$transaction = $db->begin();
		$transaction->query('DELETE FROM asyncio_tx');
		$transaction->rollback();
		same(2,$db->query('SELECT COUNT(*) FROM asyncio_tx')->value());
		throws(\RuntimeException::class,fn() : mixed => $db->transaction(function(object $transaction) : void {
			$transaction->query('DELETE FROM asyncio_tx');
			throw new \RuntimeException('abort');
		}),'abort');
		same(2,$db->query('SELECT COUNT(*) FROM asyncio_tx')->value());
		same('done',$db->transaction(function(object $transaction) : string {
			$transaction->query('UPDATE asyncio_tx SET v = ? WHERE id = ?',['z',1]);
			throws(QueryError::class,fn() : Result => $transaction->query('INSERT INTO asyncio_tx VALUES (1,\'dup\')'));
			return 'done';
		}));
		same('z',$other->query('SELECT v FROM asyncio_tx WHERE id = 1')->value());
		$waiting = async(fn() : mixed => $db->query('SELECT COUNT(*) FROM asyncio_tx')->value());
		$transaction = $db->begin();
		$transaction->query('INSERT INTO asyncio_tx VALUES (9,\'q\')');
		delay(0.05);
		$transaction->rollback();
		same(2,$waiting->await());
		$dropped = $db->begin();
		$dropped->query('DELETE FROM asyncio_tx');
		unset($dropped);
		same(2,$db->query('SELECT COUNT(*) FROM asyncio_tx')->value());
		$db->query('DROP TABLE asyncio_tx');
		$db->close();
		$other->close();
	});

	test($server.' : serialises concurrent queries and never blocks other tasks',function() use($server) : void {
		$db = new MySQL(Suite::dsn($server));
		$db->connect();
		$futures = array();
		for($i = 0;$i < 50;$i++){
			$futures []= async(fn() : mixed => $db->query('SELECT ? AS v',[$i])->value());
		}
		same(range(0,49),await($futures));
		$ticks = 0;
		$ticker = async(function() use(&$ticks) : void {
			for($i = 0;$i < 20;$i++){
				delay(0.01);
				$ticks++;
			}
		});
		$started = microtime(true);
		same(0,$db->query('SELECT SLEEP(0.3)')->value());
		truthy(microtime(true) - $started >= 0.29);
		truthy($ticks >= 10,'Only '.$ticks.' ticks ran while the query was sleeping');
		$ticker->await();
		$db->close();
	});

	test($server.' : cancels a running query and keeps the connection',function() use($server) : void {
		$db = new MySQL(Suite::dsn($server));
		$db->connect();
		$thread = $db->getThreadId();
		$started = microtime(true);
		throws(CancelledError::class,fn() : Result => $db->query('SELECT SLEEP(5)',[],new TimeoutCancellation(0.2)));
		truthy(microtime(true) - $started < 2,'The cancellation took too long');
		same(1,$db->query('SELECT 1')->value());
		same($thread,$db->getThreadId(),'The connection was replaced');
		$cancellation = new DeferredCancellation;
		$cancellation->cancel();
		throws(CancelledError::class,fn() : Result => $db->query('SELECT 1',[],$cancellation));
		$manual = new DeferredCancellation;
		$pending = async(fn() : \Throwable => throws(CancelledError::class,fn() : Result => $db->query('SELECT SLEEP(5)',[],$manual)));
		$queued = async(fn() : \Throwable => throws(CancelledError::class,fn() : Result => $db->query('SELECT 2',[],$manual)));
		delay(0.1);
		$manual->cancel();
		$pending->await();
		$queued->await();
		same(3,$db->query('SELECT 3')->value());
		$db->close();
	});

	test($server.' : survives tiny network chunks',function() use($server) : void {
		$db = new MySQL(relay(Suite::dsn($server),3));
		same(1,$db->query('SELECT 1')->value());
		$text = str_repeat('abcdefghij',500);
		same($text,$db->query('SELECT ? AS t',[$text])->value());
		same(range(1,200),$db->query('WITH RECURSIVE seq (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM seq WHERE n < 200) SELECT n FROM seq')->column('n'));
		$db->close();
	});

	test($server.' : streams large result sets with bounded memory',function() use($server) : void {
		$db = new MySQL(Suite::dsn($server));
		$db->connect();
		$db->query($db->isMariaDB() ? 'SET SESSION max_recursive_iterations = 1000000' : 'SET SESSION cte_max_recursion_depth = 1000000');
		$sql = 'WITH RECURSIVE seq (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM seq WHERE n < 200000) SELECT n,REPEAT(\'x\',100) AS pad FROM seq';
		$count = 0;
		$sum = 0;
		$used = memory(function() use($db,$sql,&$count,&$sum) : void {
			$cursor = $db->stream($sql);
			same(array('n','pad'),$cursor->columns);
			foreach($cursor as $row){
				$count++;
				$sum += $row['n'];
			}
			truthy($cursor->isClosed());
		});
		same(200000,$count);
		same(20000100000,$sum);
		truthy($used < 4 << 20,'Streaming used '.$used.' bytes');
		$cursor = $db->stream($sql);
		same(1,$cursor->fetch()['n']);
		$cursor->close();
		same(5,$db->query('SELECT 5')->value());
		$cursor = $db->stream('SELECT ? AS v',[7]);
		same(array(array('v'=>7)),$cursor->all());
		$db->close();
	});

	test($server.' : sends and receives packets above 16 MiB',function() use($server) : void {
		$db = new MySQL(Suite::dsn($server));
		$limit = intval($db->query('SELECT @@max_allowed_packet')->value());
		if($limit < 40 << 20){
			$db->close();
			skip('max_allowed_packet is only '.$limit);
		}
		$blob = random_bytes(1 << 20);
		$blob = str_repeat($blob,17).'tail';
		$result = $db->query('SELECT LENGTH(?) AS size,? AS body',[$blob,$blob]);
		same(strlen($blob),$result->first()['size']);
		truthy($result->first()['body'] === $blob,'The blob changed on the way');
		$exact = str_repeat('y',0xffffff - 1);
		same(strlen($exact),$db->query('SELECT LENGTH(\''.$exact.'\') AS size')->value());
		$db->close();
	});

	test($server.' : reconnects after the server drops an idle connection',function() use($server) : void {
		$dsn = Suite::dsn($server);
		$db = new MySQL($dsn);
		$admin = new MySQL($dsn);
		$db->connect();
		$thread = $db->getThreadId();
		$admin->query('KILL '.$thread);
		delay(0.2);
		truthy($db->isAlive() === false);
		same(1,$db->query('SELECT 1')->value());
		truthy($db->getThreadId() !== $thread);
		$transaction = $db->begin();
		$admin->query('KILL '.$db->getThreadId());
		delay(0.2);
		throws(ConnectionError::class,fn() : Result => $transaction->query('SELECT 1'));
		truthy($transaction->isActive() === false);
		same(2,$db->query('SELECT 2')->value());
		truthy($db->ping());
		$db->close();
		truthy($db->ping() === false);
		$admin->close();
	});
}

?>