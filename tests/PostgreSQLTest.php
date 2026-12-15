<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Tests;

use Tak\Asyncio\TimeoutCancellation;

use Tak\Asyncio\DeferredCancellation;

use Tak\Asyncio\Database\PostgreSQL;

use Tak\Asyncio\Database\Result;

use Tak\Asyncio\Database\Errors\QueryError;

use Tak\Asyncio\Database\Errors\ConnectionError;

use Tak\Asyncio\Database\Errors\AuthenticationError;

use Tak\Asyncio\Database\Errors\CancelledError;

use Tak\Asyncio\Database\Errors\UnsupportedError;

use function Tak\Asyncio\async;

use function Tak\Asyncio\await;

use function Tak\Asyncio\delay;

test('postgresql : authenticates with scram , md5 , cleartext and trust',function() : void {
	$dsn = Suite::dsn('postgresql');
	$db = new PostgreSQL($dsn);
	same('asyncio',$db->query('SELECT current_user')->value());
	truthy($db->getProcessId() > 0);
	truthy(intval($db->getServerVersion()) >= 10);
	same('UTF8',$db->getParameter('client_encoding'));
	$db->close();
	throws(AuthenticationError::class,fn() : Result => (new PostgreSQL(swap($dsn,['pass'=>'wrong'])))->query('SELECT 1'),'password authentication failed');
	throws(ConnectionError::class,fn() : Result => (new PostgreSQL(swap($dsn,['path'=>'/asyncio_missing_db'])))->query('SELECT 1'),'does not exist');
	throws(ConnectionError::class,fn() : Result => (new PostgreSQL('postgresql://x@127.0.0.1:1/x?connect_timeout=2'))->query('SELECT 1'));
	foreach(array('asyncio_md5','asyncio_clear','asyncio_trust') as $user){
		$other = new PostgreSQL(swap($dsn,['user'=>$user]));
		try {
			same($user,$other->query('SELECT current_user')->value());
		} catch(AuthenticationError | ConnectionError $error){
			continue;
		} finally {
			$other->close();
		}
		if($user !== 'asyncio_trust'){
			throws(AuthenticationError::class,fn() : Result => (new PostgreSQL(swap($dsn,['user'=>$user,'pass'=>'wrong'])))->query('SELECT 1'));
		}
	}
});

test('postgresql : connects over TLS',function() : void {
	$db = new PostgreSQL(swap(Suite::dsn('postgresql'),['options'=>['tls'=>'1','verify'=>'0']]));
	try {
		$secure = $db->query('SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()')->value();
	} catch(ConnectionError $error){
		str_contains($error->getMessage(),'does not support TLS') ? skip('The server has no TLS support') : throw $error;
	}
	same(true,$secure);
	same('x',$db->query('SELECT $1::text',['x'])->value());
	$db->close();
});

test('postgresql : decodes the simple and extended protocols the same way',function() : void {
	$db = new PostgreSQL(Suite::dsn('postgresql'));
	$db->query('DROP TABLE IF EXISTS asyncio_types');
	$db->query('CREATE TABLE asyncio_types (
		id SERIAL PRIMARY KEY,small INT2,medium INT4,big INT8,real4 FLOAT4,real8 FLOAT8,money NUMERIC(20,4),flag BOOL,
		day DATE,moment TIMESTAMP,stamp TIMESTAMPTZ,span INTERVAL,name VARCHAR(64),body TEXT,raw BYTEA,doc JSONB,ident UUID,
		numbers INT4[],words TEXT[],grid INT8[][],flags BOOL[],blobs BYTEA[],nothing INT4
	)');
	$raw = random_bytes(300).chr(0).chr(255).chr(39).chr(92);
	$insert = $db->query('INSERT INTO asyncio_types (small,medium,big,real4,real8,money,flag,day,moment,stamp,span,name,body,raw,doc,ident,numbers,words,grid,flags,blobs,nothing) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?) RETURNING id',[
		-32768,-2147483648,PHP_INT_MIN,1.5,-2.25e100,'1234567890123456.7891',true,
		'2024-02-29',new \DateTimeImmutable('2024-02-29 23:59:58.123456'),'2001-09-09 01:46:40+00','1 day 02:03:04','سلام 🌍',str_repeat('x',70000),$raw,['a'=>[1,2,3]],'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11',
		[1,null,3],['plain','with space','quo"te','back\\slash','NULL',strval(null),'{}'],[[1,2],[3,4]],[true,false],[$raw,'x'],null
	]);
	same(1,$insert->affectedRows);
	same(1,$insert->value('id'));
	same('INSERT 0 1',$insert->info);
	$expected = array(
		'id'=>1,'small'=>-32768,'medium'=>-2147483648,'big'=>PHP_INT_MIN,'real4'=>1.5,'real8'=>-2.25e100,'money'=>'1234567890123456.7891','flag'=>true,
		'day'=>'2024-02-29','moment'=>'2024-02-29 23:59:58.123456','span'=>'1 day 02:03:04','name'=>'سلام 🌍','body'=>str_repeat('x',70000),'raw'=>$raw,'ident'=>'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11',
		'numbers'=>array(1,null,3),'words'=>array('plain','with space','quo"te','back\\slash','NULL',strval(null),'{}'),'grid'=>array(array(1,2),array(3,4)),'flags'=>array(true,false),'blobs'=>array($raw,'x'),'nothing'=>null
	);
	foreach(array('simple'=>$db->query('SELECT * FROM asyncio_types'),'extended'=>$db->execute('SELECT * FROM asyncio_types')) as $protocol => $result){
		$row = $result->first();
		same(array(1,2,3),json_decode($row['doc'],true)['a'],$protocol.' json');
		truthy(str_starts_with($row['stamp'],'2001-09-09'),$protocol.' timestamptz');
		unset($row['doc'],$row['stamp']);
		same($expected,$row,'The '.$protocol.' protocol decoded another row');
		same(23,count($result->columns));
	}
	$special = $db->query('SELECT \'NaN\'::float8 AS a,\'Infinity\'::float8 AS b,\'-Infinity\'::float4 AS c,$1::float8 AS d,$2::bool AS e,$3::int AS f',[NAN,false,true])->first();
	truthy(is_nan($special['a']) and $special['b'] === INF and $special['c'] === - INF and is_nan($special['d']));
	same(array(false,1),array($special['e'],$special['f']));
	$db->query('DROP TABLE asyncio_types');
	$db->close();
});

test('postgresql : rewrites placeholders without touching casts and operators',function() : void {
	$db = new PostgreSQL(Suite::dsn('postgresql'));
	same(array('a'=>1,'b'=>'two'),$db->query('SELECT $1::int AS a,$2::text AS b',[1,'two'])->first());
	same(array('a'=>1,'b'=>'two'),$db->query('SELECT ?::int AS a,?::text AS b',[1,'two'])->first());
	same(array('x'=>5,'y'=>'5:name','z'=>5),$db->query('SELECT :id::int AS x,:id::text || \':name\' AS y,:id::int AS z /* :skipped ? */',['id'=>5])->first());
	same('it\'s ? :not',$db->query('SELECT \'it\'\'s ? :not\' AS s')->value());
	same('a\\',$db->query('SELECT \'a\\\' AS s,:v::int AS v',['v'=>1])->value());
	same('$1 ? :x',$db->query('SELECT $tag$$1 ? :x$tag$ AS s,?::int AS v',[1])->value());
	same(true,$db->query('SELECT \'{"a":1}\'::jsonb ? $1 AS has',['a'])->value());
	same(true,$db->query('SELECT \'{"a":1}\'::jsonb ?? ?::text AS has',['a'])->value());
	$statement = $db->prepare('SELECT ?::int + ?::int AS total');
	same(3,$statement->execute([1,2])->value());
	same(30,$statement->execute([10,20])->value());
	throws(\InvalidArgumentException::class,fn() : Result => $statement->execute([1]),'expects 2 parameters');
	$statement->close();
	throws(\InvalidArgumentException::class,fn() : Result => $db->query('SELECT :missing::int',['other'=>1]),'missing');
	throws(QueryError::class,fn() : object => $db->prepare('SELEC nothing'));
	for($i = 0;$i < 300;$i++){
		same($i,$db->query('SELECT $1::int + '.$i.' AS v',[0])->value());
	}
	same(1,$db->query('SELECT $1::int AS v',[1])->value());
	$db->close();
});

test('postgresql : reports errors , notices and notifications',function() : void {
	$db = new PostgreSQL(Suite::dsn('postgresql'));
	$error = throws(QueryError::class,fn() : Result => $db->query('SELEC 1'));
	same('42601',$error->state);
	same('SELEC 1',$error->query);
	same('ERROR',$error->details['severity']);
	same('1',$error->details['position']);
	$error = throws(QueryError::class,fn() : Result => $db->query('SELECT * FROM asyncio_missing_table WHERE id = $1',[1]));
	same('42P01',$error->getState());
	same(2,$db->query('SELECT 2')->value());
	$result = $db->query('SELECT 1 AS a;SELECT 2 AS b UNION ALL SELECT 3;SET application_name = \'changed\'');
	same(array(array('a'=>1)),$result->all());
	same(array(2,3),$result->nextResult()->column('b'));
	same('SET',$result->nextResult()->nextResult()->info);
	same('changed',$db->getParameter('application_name'));
	throws(QueryError::class,fn() : Result => $db->query('SELECT 1;SELEC 2;SELECT 3'));
	same(4,$db->query('SELECT 4')->value());
	same(0,count($db->query(strval(null))));
	$notices = array();
	$db->onNotice(function(array $fields) use(&$notices) : void {
		$notices []= $fields['message'];
	});
	$db->query('DO $$ BEGIN RAISE NOTICE \'hello %\',42; END $$');
	same(array('hello 42'),$notices);
	$events = array();
	$db->onNotification(function(string $channel,string $payload,int $pid) use(&$events) : void {
		$events []= array($channel,$payload);
	});
	$db->query('LISTEN asyncio_channel');
	$other = new PostgreSQL(Suite::dsn('postgresql'));
	$other->query('SELECT pg_notify($1,$2)',['asyncio_channel','ping']);
	$other->close();
	$db->query('SELECT 1');
	same(array(array('asyncio_channel','ping')),$events);
	$db->query('CREATE TEMP TABLE asyncio_copy (line TEXT)');
	throws(UnsupportedError::class,fn() : Result => $db->query('COPY asyncio_copy FROM STDIN'));
	throws(UnsupportedError::class,fn() : Result => $db->query('COPY (SELECT 1) TO STDOUT'));
	same(5,$db->query('SELECT 5')->value());
	$db->close();
	throws(ConnectionError::class,fn() : Result => $db->query('SELECT 1'),'closed');
});

test('postgresql : commits , rolls back and nests transactions',function() : void {
	$dsn = Suite::dsn('postgresql');
	$db = new PostgreSQL($dsn);
	$other = new PostgreSQL($dsn);
	$db->query('DROP TABLE IF EXISTS asyncio_tx');
	$db->query('CREATE TABLE asyncio_tx (id INT PRIMARY KEY,v TEXT)');
	$transaction = $db->begin('SERIALIZABLE');
	truthy($db->inTransaction());
	same('serializable',$transaction->query('SHOW transaction_isolation')->value());
	$transaction->query('INSERT INTO asyncio_tx VALUES (1,\'a\')');
	same(0,$other->query('SELECT COUNT(*) FROM asyncio_tx')->value());
	$inner = $transaction->begin();
	$inner->query('INSERT INTO asyncio_tx VALUES ($1,$2)',[2,'b']);
	throws(QueryError::class,fn() : Result => $inner->query('INSERT INTO asyncio_tx VALUES (1,\'dup\')'));
	throws(QueryError::class,fn() : Result => $inner->query('SELECT 1'),'aborted');
	$inner->rollback();
	same(1,$transaction->query('SELECT COUNT(*) FROM asyncio_tx')->value());
	$kept = $transaction->begin();
	$kept->execute('INSERT INTO asyncio_tx VALUES (3,\'c\')');
	$kept->commit();
	$transaction->commit();
	truthy($db->inTransaction() === false);
	same(array(1,3),$other->query('SELECT id FROM asyncio_tx ORDER BY id')->column('id'));
	throws(\RuntimeException::class,fn() : mixed => $db->transaction(function(object $transaction) : void {
		$transaction->query('DELETE FROM asyncio_tx');
		throw new \RuntimeException('abort');
	}),'abort');
	same(2,$db->query('SELECT COUNT(*) FROM asyncio_tx')->value());
	same('done',$db->transaction(function(object $transaction) : string {
		$transaction->query('UPDATE asyncio_tx SET v = :v WHERE id = :id',['v'=>'z','id'=>1]);
		return 'done';
	},'READ COMMITTED'));
	same('z',$other->query('SELECT v FROM asyncio_tx WHERE id = 1')->value());
	$dropped = $db->begin();
	$dropped->query('DELETE FROM asyncio_tx');
	unset($dropped);
	same(2,$db->query('SELECT COUNT(*) FROM asyncio_tx')->value());
	throws(\InvalidArgumentException::class,fn() : object => $db->begin('SERIALIZABLE; DROP TABLE asyncio_tx'));
	$db->query('DROP TABLE asyncio_tx');
	$db->close();
	$other->close();
});

test('postgresql : prepares a cached statement again after the table changes',function() : void {
	$db = new PostgreSQL(Suite::dsn('postgresql'));
	$db->query('DROP TABLE IF EXISTS asyncio_cache');
	$db->query('CREATE TABLE asyncio_cache (id INT)');
	$db->query('INSERT INTO asyncio_cache VALUES (1)');
	same(array('id'=>1),$db->query('SELECT * FROM asyncio_cache WHERE id = $1',[1])->first());
	$db->query('ALTER TABLE asyncio_cache ADD COLUMN extra TEXT DEFAULT \'new\'');
	same(array('id'=>1,'extra'=>'new'),$db->query('SELECT * FROM asyncio_cache WHERE id = $1',[1])->first());
	$db->query('DEALLOCATE ALL');
	same(array('id'=>1,'extra'=>'new'),$db->query('SELECT * FROM asyncio_cache WHERE id = $1',[1])->first());
	$db->query('DROP TABLE asyncio_cache');
	$db->close();
	$uncached = new PostgreSQL(swap(Suite::dsn('postgresql'),['options'=>['statement_cache'=>'0']]));
	same(3,$uncached->query('SELECT $1::int + $2::int',[1,2])->value());
	same(7,$uncached->query('SELECT $1::int + $2::int',[3,4])->value());
	$uncached->close();
});

test('postgresql : serialises concurrent queries and never blocks other tasks',function() : void {
	$db = new PostgreSQL(Suite::dsn('postgresql'));
	$db->connect();
	$futures = array();
	for($i = 0;$i < 50;$i++){
		$futures []= async(fn() : mixed => $db->query('SELECT $1::int AS v',[$i])->value());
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
	$db->query('SELECT pg_sleep(0.3)');
	truthy(microtime(true) - $started >= 0.29);
	truthy($ticks >= 10,'Only '.$ticks.' ticks ran while the query was sleeping');
	$ticker->await();
	$db->close();
});

test('postgresql : cancels a running query and keeps the connection',function() : void {
	$db = new PostgreSQL(Suite::dsn('postgresql'));
	$db->connect();
	$pid = $db->getProcessId();
	$started = microtime(true);
	throws(CancelledError::class,fn() : Result => $db->query('SELECT pg_sleep(5)',[],new TimeoutCancellation(0.2)));
	truthy(microtime(true) - $started < 2,'The cancellation took too long');
	same(1,$db->query('SELECT 1')->value());
	same($pid,$db->getProcessId(),'The connection was replaced');
	$manual = new DeferredCancellation;
	$pending = async(fn() : \Throwable => throws(CancelledError::class,fn() : Result => $db->query('SELECT pg_sleep(5)',[],$manual)));
	$queued = async(fn() : \Throwable => throws(CancelledError::class,fn() : Result => $db->query('SELECT 2',[],$manual)));
	delay(0.1);
	$manual->cancel();
	$pending->await();
	$queued->await();
	same(3,$db->query('SELECT 3')->value());
	same($pid,$db->query('SELECT pg_backend_pid()')->value());
	$db->close();
});

test('postgresql : survives tiny network chunks',function() : void {
	$db = new PostgreSQL(relay(Suite::dsn('postgresql'),3));
	same(1,$db->query('SELECT 1')->value());
	$text = str_repeat('abcdefghij',500);
	same($text,$db->query('SELECT $1::text AS t',[$text])->value());
	same(range(1,200),$db->query('SELECT generate_series(1,200) AS n')->column('n'));
	$db->close();
});

test('postgresql : streams large result sets with bounded memory',function() : void {
	$db = new PostgreSQL(Suite::dsn('postgresql'));
	$sql = 'SELECT n,repeat(\'x\',100) AS pad FROM generate_series(1,200000) AS n';
	$count = 0;
	$sum = 0;
	$used = memory(function() use($db,$sql,&$count,&$sum) : void {
		$cursor = $db->stream($sql);
		same(array('n','pad'),$cursor->columns);
		foreach($cursor as $row){
			$count++;
			$sum += $row['n'];
		}
	});
	same(200000,$count);
	same(20000100000,$sum);
	truthy($used < 4 << 20,'Streaming used '.$used.' bytes');
	$cursor = $db->stream($sql);
	same(1,$cursor->fetch()['n']);
	$cursor->close();
	same(5,$db->query('SELECT 5')->value());
	same(array(array('v'=>7)),$db->stream('SELECT $1::int AS v',[7])->all());
	$big = str_repeat(random_bytes(1 << 16),80);
	truthy($db->query('SELECT $1::bytea AS b',[$big])->value() === $big,'The bytea changed on the way');
	$db->close();
});

test('postgresql : reconnects after the server drops an idle connection',function() : void {
	$dsn = Suite::dsn('postgresql');
	$db = new PostgreSQL($dsn);
	$admin = new PostgreSQL($dsn);
	$db->connect();
	$pid = $db->getProcessId();
	$admin->query('SELECT pg_terminate_backend($1)',[$pid]);
	delay(0.2);
	try {
		same(1,$db->query('SELECT 1')->value());
	} catch(QueryError | ConnectionError $error){
		same(1,$db->query('SELECT 1')->value());
	}
	truthy($db->getProcessId() !== $pid);
	$transaction = $db->begin();
	$admin->query('SELECT pg_terminate_backend($1)',[$db->getProcessId()]);
	delay(0.2);
	throws(\Exception::class,fn() : Result => $transaction->query('SELECT 1'));
	throws(\Exception::class,fn() : Result => $transaction->query('SELECT 1'));
	truthy($transaction->isActive() === false);
	same(2,$db->query('SELECT 2')->value());
	truthy($db->ping());
	$db->close();
	truthy($db->ping() === false);
	$admin->close();
});

?>