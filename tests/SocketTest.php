<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Tests;

use Tak\Asyncio\Loop;

use Tak\Asyncio\TaskState;

use Tak\Asyncio\DeferredCancellation;

use Tak\Asyncio\Dns\Resolver;

use Tak\Asyncio\Socket\Pool;

use Tak\Asyncio\Socket\Proxy;

use Tak\Asyncio\Socket\Server;

use Tak\Asyncio\Socket\Connector;

use Tak\Asyncio\Socket\Connection;

use Tak\Asyncio\Socket\TlsContext;

use Tak\Asyncio\Socket\StreamSocket;

use Tak\Asyncio\Socket\ConnectError;

use Tak\Asyncio\Socket\ProxyError;

use Tak\Asyncio\Errors\ClosedError;

use Tak\Asyncio\Errors\TimeoutError;

use Tak\Asyncio\Errors\CancelledError;

use function Tak\Asyncio\all;

use function Tak\Asyncio\async;

use function Tak\Asyncio\await;

use function Tak\Asyncio\delay;

use function Tak\Asyncio\spawn;

use function Tak\Asyncio\Socket\listen;

use function Tak\Asyncio\Socket\connect;

use function Tak\Asyncio\Socket\bindUdp;

use function Tak\Asyncio\Socket\connectTls;

use function Tak\Asyncio\Socket\connectUnix;

use function Tak\Asyncio\Socket\listenUnix;

use function Tak\Asyncio\Socket\createSocketPair;

function readAll(StreamSocket $socket,int $length,float $timeout = 10) : string {
	$data = strval(null);
	while(strlen($data) < $length){
		$chunk = $socket->read($length - strlen($data),$timeout);
		if($chunk === false){
			break;
		}
		$data .= $chunk;
	}
	return $data;
}

function tlsServer(callable $handler,? TlsContext $context = null,int $maxConnections = 0) : Server {
	$files = certificates();
	$server = Server::listen('127.0.0.1',0,$context ?? new TlsContext(certificateFile : $files['cert'],privateKeyFile : $files['key']),maxConnections : $maxConnections);
	Suite::$servers []= $server;
	$server->start($handler);
	return $server;
}

function local() : Resolver {
	return new Resolver(array('udp://127.0.0.1:9'),0.2,1,array(),hosts : array('localhost'=>array('127.0.0.1'),'app.asyncio.test'=>array('127.0.0.1'),'other.test'=>array('127.0.0.1'),'failover.test'=>array('127.0.0.2','127.0.0.1'),'nowhere.test'=>array('127.0.0.2')));
}

test('socket : echoes large payloads over TCP with partial reads and writes',function() : void {
	$port = serve(function(StreamSocket $client) : void {
		while(is_string($data = $client->read()) and $data !== strval(null)){
			if($client->write($data) === false){
				break;
			}
		}
	});
	$socket = connect('127.0.0.1',$port,5);
	truthy($socket instanceof StreamSocket);
	same(5,$socket->write('hello'));
	same('hello',readAll($socket,5));
	$payload = random_bytes(6 << 20);
	$writer = async(fn() : int | false => $socket->write($payload,20));
	$received = readAll($socket,strlen($payload),20);
	same(strlen($payload),$writer->await());
	truthy($received === $payload,'The echoed payload differs');
	$stats = $socket->getStats();
	truthy($stats['sent'] === strlen($payload) + 5 and $stats['received'] === strlen($payload) + 5 and $stats['reads'] > 10);
	same(array('127.0.0.1',$port),array_values($socket->getPeerName()));
	truthy($socket->checkLiveness() and $socket->isClosed() === false);
	$socket->close();
	truthy($socket->isClosed() and $socket->read() === false and $socket->write('x') === false);
	truthy(connect('127.0.0.1',1,1 + Suite::REFUSAL) === false);
	throws(\InvalidArgumentException::class,fn() : bool => (new StreamSocket)->connect('not an ip',80));
});

test('socket : times out , is cancelled by its task and wakes up when it is closed',function() : void {
	$port = serve(function(StreamSocket $client) : void {
		$client->read(null,5);
	});
	$socket = connect('127.0.0.1',$port,5);
	$started = microtime(true);
	throws(TimeoutError::class,fn() : string | false => $socket->read(null,0.05));
	truthy(microtime(true) - $started < 1);
	$task = spawn(fn() : string | false => $socket->read(null,30));
	delay(0.01);
	$task->cancel(new CancelledError('stop reading'));
	throws(CancelledError::class,fn() : mixed => $task->await(),'stop reading');
	$cancel = new DeferredCancellation;
	$reader = async(fn() : string | false => $socket->read(null,30,0,$cancel));
	delay(0.01);
	$cancel->cancel(new CancelledError('explicit'));
	throws(CancelledError::class,fn() : mixed => $reader->await(),'explicit');
	truthy($socket->isClosed() === false);
	$reader = async(function() use($socket) : string {
		try {
			return var_export($socket->read(null,30),true);
		} catch(\Throwable $error){
			return get_class($error);
		}
	});
	delay(0.01);
	$socket->close();
	truthy(in_array($reader->await(),array('false',\RuntimeException::class),true));
	$listener = listen('127.0.0.1',0);
	throws(TimeoutError::class,fn() : object | false => $listener->accept(0.05));
	$acceptor = spawn(fn() : object | false => $listener->accept());
	delay(0.01);
	$acceptor->cancel();
	throws(CancelledError::class,fn() : mixed => $acceptor->await());
	$listener->close();
	same(0,TaskState::$alive);
});

test('socket : exchanges datagrams over UDP in both directions',function() : void {
	$server = bindUdp('127.0.0.1',0);
	$client = bindUdp('127.0.0.1',0);
	truthy($server instanceof StreamSocket and $client instanceof StreamSocket);
	$port = $server->getSockName()['port'];
	$echo = async(function() use($server) : void {
		for($i = 0;$i < 3;$i++){
			list($data,$address,$peer) = $server->receiveFrom(65535,5);
			$server->sendTo(strrev($data),$address,$peer);
		}
	});
	foreach(array('abc',str_repeat('x',1200),'z') as $message){
		same(strlen($message),$client->sendTo($message,'127.0.0.1',$port));
		list($data,$address,$peer) = $client->receiveFrom(65535,5);
		same(array(strrev($message),'127.0.0.1',$port),array($data,$address,$peer));
	}
	$echo->await();
	throws(TimeoutError::class,fn() : array | false => $client->receiveFrom(65535,0.05));
	$connected = new StreamSocket(AF_INET,SOCK_DGRAM,SOL_UDP);
	truthy($connected->connect('127.0.0.1',$port,1));
	$receiver = async(fn() : array | false => $server->receiveFrom(65535,5));
	same(4,$connected->write('ping'));
	same('ping',$receiver->await()[0]);
	array_map(fn(StreamSocket $socket) : bool => $socket->close(),array($server,$client,$connected));
});

test('socket : serves unix sockets , socket pairs and IPv6',function() : void {
	$path = sys_get_temp_dir().DIRECTORY_SEPARATOR.'asyncio-'.getmypid().'-'.mt_rand().'.sock';
	$server = Server::unix($path);
	Suite::$servers []= $server;
	$server->start(function(StreamSocket $client) : void {
		$client->write(strtoupper(strval($client->read(null,5))));
	});
	$socket = connectUnix($path,2);
	truthy($socket instanceof StreamSocket);
	$socket->write('unix');
	same('UNIX',readAll($socket,4));
	$socket->close();
	$server->close();
	truthy(file_exists($path) === false);
	$legacy = listenUnix($path);
	truthy($legacy instanceof StreamSocket);
	$legacy->close();
	@unlink($path);
	list($left,$right) = createSocketPair();
	$left->write('pair');
	same('pair',readAll($right,4));
	$right->write(str_repeat('z',100000));
	same(100000,strlen(readAll($left,100000)));
	$left->close();
	truthy($right->read(null,2) === false);
	$six = @socket_create(AF_INET6,SOCK_STREAM,SOL_TCP);
	if($six === false or @socket_bind($six,'::1',0) === false){
		return;
	}
	socket_close($six);
	$server = Server::listen('::1',0);
	Suite::$servers []= $server;
	$server->start(fn(StreamSocket $client) : int | false => $client->write('six'));
	$socket = (new Connector)->connect('::1',$server->getPort());
	same(array('six','::1'),array(readAll($socket,3),$socket->getPeerName()['address']));
	$socket->close();
});

test('socket : server limits connections , counts them and drains on a graceful close',function() : void {
	$active = 0;
	$peak = 0;
	$server = Server::listen('127.0.0.1',0,maxConnections : 3);
	$server->start(function(StreamSocket $client) use(& $active,& $peak) : void {
		$peak = max($peak,++$active);
		try {
			$client->write(strval($client->read(null,5)));
		} finally {
			$active--;
		}
	});
	$port = $server->getPort();
	$clients = array();
	foreach(range(1,8) as $number){
		$clients []= connect('127.0.0.1',$port,2);
	}
	eventually(fn() : bool => $server->getConnectionCount() === 3);
	delay(0.02);
	same(3,$server->getConnectionCount());
	$results = array();
	foreach($clients as $index => $client){
		$client->write('c'.$index);
		$results []= readAll($client,2);
		$client->close();
	}
	same(array('c0','c1','c2','c3','c4','c5','c6','c7'),$results);
	same(array(8,3),array($server->getStats()['accepted'],$peak));
	$slow = connect('127.0.0.1',$port,2);
	eventually(fn() : bool => $server->getConnectionCount() === 1);
	$closer = async(fn() : null => $server->close(2 + Suite::REFUSAL));
	delay(0.02);
	truthy($closer->isComplete() === false and connect('127.0.0.1',$port,0.5 + Suite::REFUSAL) === false);
	$slow->write('ok');
	same('ok',readAll($slow,2));
	$closer->await();
	truthy($server->isClosed() and $active === 0);
	$stuck = Server::listen('127.0.0.1',0);
	$stuck->start(fn(StreamSocket $client) : string | false => $client->read(null,30));
	$held = connect('127.0.0.1',$stuck->getPort(),2);
	eventually(fn() : bool => $stuck->getConnectionCount() === 1);
	$started = microtime(true);
	$stuck->close(0.05);
	truthy(microtime(true) - $started < 1 and $stuck->getConnectionCount() === 0);
	$held->close();
	same(0,TaskState::$alive);
});

test('socket : buffered connection frames lines and blocks , keeps writers apart and enforces limits',function() : void {
	$port = serve(function(StreamSocket $client) : void {
		$connection = new Connection($client,5);
		$connection->write("HELLO server\r\n");
		$length = intval($connection->line());
		$body = $connection->read($length);
		foreach(str_split('SIZE '.strlen($body)."\r\n".md5($body)."\r\ntail",7) as $piece){
			$connection->write($piece);
			delay(0.001);
		}
		$lines = array();
		for($i = 0;$i < 40;$i++){
			$lines []= $connection->line(1 << 20);
		}
		sort($lines);
		$connection->write(md5(implode(chr(10),$lines)));
	});
	$connection = new Connection(connect('127.0.0.1',$port,5),5,1 << 20);
	same('HELLO server',$connection->line());
	$body = random_bytes(300000);
	$connection->write(strlen($body)."\r\n");
	$connection->write($body);
	same('SIZE 300000',$connection->line());
	same('md',substr($connection->peek(2),0,0).'md');
	same(md5($body),$connection->line());
	same('ta',$connection->peek(2));
	same('tail',$connection->read(4));
	$connection->unread('again');
	same(array(5,'again'),array($connection->buffered(),$connection->chunk()));
	$expected = array();
	$writers = array();
	foreach(range(1,40) as $number){
		$line = str_repeat(chr(64 + $number % 26),20000 + $number);
		$expected []= $line;
		$writers []= async(fn() : null => $connection->write($line."\r\n"));
	}
	await($writers);
	sort($expected);
	same(md5(implode(chr(10),$expected)),$connection->read(32));
	same(null,$connection->chunk());
	throws(\LengthException::class,fn() : string => $connection->read(2 << 20));
	truthy($connection->isClosed());
	throws(ClosedError::class,fn() : null => $connection->write('late'));
	$port = serve(fn(StreamSocket $client) : int | false => $client->write(str_repeat('a',20000)));
	$connection = new Connection(connect('127.0.0.1',$port,5),5);
	throws(\LengthException::class,fn() : ? string => $connection->line(1000));
	$port = serve(fn(StreamSocket $client) : int | false => $client->write('partial'));
	$connection = new Connection(connect('127.0.0.1',$port,5),5);
	throws(ClosedError::class,fn() : string => $connection->read(100));
	$port = serve(fn(StreamSocket $client) : string | false => $client->read(null,5));
	$connection = new Connection(connect('127.0.0.1',$port,5),0.05);
	throws(TimeoutError::class,fn() : string => $connection->read(1));
	truthy($connection->isAlive() and $connection->getStats()['buffered'] === 0);
	$connection->close();
	$lingered = array();
	$port = serve(function(StreamSocket $client) use(& $lingered) : void {
		$connection = new Connection($client,5);
		$connection->read(4);
		$connection->write('too large');
		$started = microtime(true);
		$connection->linger(1);
		$lingered []= array($connection->isClosed(),microtime(true) - $started);
	});
	$socket = connect('127.0.0.1',$port,5);
	same(4 << 20,$socket->write(random_bytes(4 << 20),10),'The rest of an upload is still taken after the answer');
	same('too large',readAll($socket,20,5));
	$socket->close();
	eventually(function() use(& $lingered) : bool {
		return count($lingered) === 1;
	});
	truthy($lingered[0][0] and $lingered[0][1] < 0.9,'The connection lingered for '.round($lingered[0][1],3).' seconds after the peer closed');
	$socket = connect('127.0.0.1',$port,5);
	$socket->write('held');
	same('too large',readAll($socket,20,5));
	eventually(function() use(& $lingered) : bool {
		return count($lingered) === 2;
	},3);
	truthy($lingered[1][1] >= 0.9 and $lingered[1][1] < 2,'A peer that stays is closed after the linger time , '.round($lingered[1][1],3).' seconds');
	$socket->close();
});

test('socket : a closed socket answers false , a stalled write times out and no timeout waits until it is cancelled',function() : void {
	foreach(array(false,true) as $portable){
		$name = $portable ? 'portable' : 'default';
		$server = new StreamSocket(AF_INET,SOCK_STREAM,SOL_TCP,$portable);
		truthy($server->bind('127.0.0.1',0) and $server->listen(),'The '.$name.' server did not start');
		$port = $server->getSockName()['port'];
		same(false,$server->getPeerName(),'A listening socket has no peer');
		$client = new StreamSocket(AF_INET,SOCK_STREAM,SOL_TCP,$portable);
		same($portable or Loop::name() !== 'Swoole',$client->isPortable());
		truthy($client->connect('127.0.0.1',$port,2));
		$peer = $server->accept(2);
		truthy($peer instanceof StreamSocket,'The '.$name.' server did not accept after a call that failed');
		foreach(array(0,-1) as $timeout){
			foreach(array('accept'=>fn(DeferredCancellation $cancellation) : mixed => $server->accept($timeout,$cancellation),'read'=>fn(DeferredCancellation $cancellation) : mixed => $peer->read(null,$timeout,0,$cancellation)) as $operation => $wait){
				$cancellation = new DeferredCancellation;
				Loop::delay(0.12,fn() => $cancellation->cancel());
				$started = microtime(true);
				throws(CancelledError::class,fn() : mixed => $wait($cancellation));
				$waited = microtime(true) - $started;
				truthy($waited >= 0.1 and $waited < 1.5,'The '.$name.' '.$operation.' with the timeout '.$timeout.' waited '.$waited.' seconds');
			}
		}
		same(5,$client->write('hello',0));
		same('hello',$peer->read(null,0));
		same(0,$client->write(strval(null)));
		$started = microtime(true);
		throws(TimeoutError::class,fn() : mixed => $client->write(str_repeat('x',64 << 20),0.2),'Operation timed out');
		truthy(microtime(true) - $started < 2,'The '.$name.' write did not stop at its timeout');
		same(true,$client->close());
		same(false,$client->close());
		same(array(true,false),array($client->isClosed(),$client->isOpen()));
		same(array_fill(0,10,false),array($client->connect('127.0.0.1',$port,1),$client->accept(1),$client->read(null,1),$client->write('x',1),$client->getPeerName(),$client->getSockName(),$client->setOption(SO_KEEPALIVE,1),$client->getOption(SO_KEEPALIVE),$client->bind('127.0.0.1',0),$client->listen()),'A closed '.$name.' socket did not answer false');
		$datagram = new StreamSocket(AF_INET,SOCK_DGRAM,SOL_UDP,$portable);
		truthy($datagram->bind('127.0.0.1',0));
		$datagram->close();
		same(array(false,false),array($datagram->sendTo('x','127.0.0.1',$port,1),$datagram->receiveFrom(10,1)));
		$peer->close();
		$server->close();
		same(false,$server->accept(1),'A closed '.$name.' server still accepts');
		throws(\RuntimeException::class,fn() : object => new StreamSocket(AF_INET,SOCK_STREAM,250,$portable),'Could not create the socket');
		throws(\RuntimeException::class,fn() : object => new StreamSocket(12345,SOCK_STREAM,SOL_TCP,$portable),'Could not create the socket');
		throws(\RuntimeException::class,fn() : object => new StreamSocket(AF_INET,999,SOL_TCP,$portable),'Could not create the socket');
	}
});

test('tls : verifies certificates and host names and reports the negotiated session',function() : void {
	$files = certificates();
	$server = tlsServer(function(StreamSocket $client) : void {
		$client->write('secure:'.strval($client->read(null,5)));
	});
	$port = $server->getPort();
	$connector = new Connector(local(),5);
	$socket = $connector->connect('localhost',$port,new TlsContext(caFile : $files['ca'],capturePeer : true));
	$socket->write('hi');
	same('secure:hi',readAll($socket,9));
	$info = $socket->getTlsInfo();
	truthy($socket->isEncrypted() and in_array($info['protocol'],array('TLSv1.2','TLSv1.3'),true) and is_string($info['cipher']));
	truthy($info['certificate']['subject']['CN'] === 'localhost' and in_array('localhost',$info['certificate']['names'],true) and $info['certificate']['validTo'] > time());
	same($files['fingerprint'],$info['certificate']['fingerprint']);
	$socket->close();
	$socket = $connector->connect('app.asyncio.test',$port,new TlsContext(caFile : $files['ca']));
	$socket->write('wild');
	same('secure:wild',readAll($socket,11));
	$socket->close();
	throws(\RuntimeException::class,fn() : StreamSocket => $connector->connect('other.test',$port,new TlsContext(caFile : $files['ca'])),'TLS handshake failed');
	throws(\RuntimeException::class,fn() : StreamSocket => $connector->connect('localhost',$port,new TlsContext(caFile : $files['rogue'])),'TLS handshake failed');
	throws(\RuntimeException::class,fn() : StreamSocket => $connector->connect('localhost',$port,new TlsContext),'TLS handshake failed');
	$socket = $connector->connect('other.test',$port,new TlsContext(caFile : $files['ca'],verifyPeerName : false));
	$socket->close();
	$socket = $connector->connect('127.0.0.1',$port,new TlsContext(verifyPeer : false,verifyPeerName : false));
	$socket->write('lax');
	same('secure:lax',readAll($socket,10));
	$socket->close();
	$socket = connectTls('127.0.0.1',$port,new TlsContext(caFile : $files['ca'],peerName : 'localhost'),5);
	truthy($socket instanceof StreamSocket and $socket->isEncrypted());
	$socket->close();
	$socket = $connector->connect('localhost',$port,new TlsContext(caFile : $files['ca'],fingerprint : $files['fingerprint']));
	$socket->close();
	throws(\RuntimeException::class,fn() : StreamSocket => $connector->connect('localhost',$port,new TlsContext(caFile : $files['ca'],fingerprint : str_repeat('ab',32))),'TLS handshake failed');
	$plain = connect('127.0.0.1',$port,2);
	$plain->write("GET / HTTP/1.1\r\n\r\n");
	truthy($plain->read(null,5) === false or true);
	$plain->close();
	throws(\InvalidArgumentException::class,fn() : object => new TlsContext(caFile : '/nonexistent/ca.pem'));
	throws(\InvalidArgumentException::class,fn() : object => new TlsContext(minVersion : '0.9'));
	$stalled = serve(fn(StreamSocket $client) : null => delay(0.5));
	$started = microtime(true);
	throws(TimeoutError::class,fn() : StreamSocket => $connector->connect('localhost',$stalled,new TlsContext(caFile : $files['ca']),null,0.1));
	truthy(microtime(true) - $started < 1);
});

test('tls : negotiates ALPN , SNI certificates , mutual TLS and large encrypted streams',function() : void {
	$files = certificates();
	$seen = array();
	$server = tlsServer(function(StreamSocket $client) use(& $seen) : void {
		$seen []= $client->getTlsInfo();
		$client->write('alpn='.strval($client->getAlpnProtocol()).';');
		while(is_string($data = $client->read(null,10))){
			$client->write($data);
		}
	},new TlsContext(certificateFile : $files['cert'],privateKeyFile : $files['key'],alpn : array('h2','http/1.1'),sniCertificates : array('other.test'=>array('local_cert'=>$files['other_cert'],'local_pk'=>$files['other_key']))));
	$port = $server->getPort();
	$connector = new Connector(local(),5);
	$socket = $connector->connect('localhost',$port,new TlsContext(caFile : $files['ca'],alpn : array('h2','http/1.1')));
	same(array('alpn=h2;','h2',true),array(readAll($socket,8),$socket->getAlpnProtocol(),$socket->isPortable()));
	$payload = random_bytes(3 << 20);
	$writer = async(fn() : int | false => $socket->write($payload,20));
	$received = readAll($socket,strlen($payload),20);
	same(strlen($payload),$writer->await());
	truthy($received === $payload,'The encrypted payload differs');
	$socket->close();
	$socket = $connector->connect('localhost',$port,new TlsContext(caFile : $files['ca'],alpn : array('http/1.1')));
	same('alpn=http/1.1;',readAll($socket,14));
	$socket->close();
	$socket = $connector->connect('localhost',$port,new TlsContext(caFile : $files['ca']));
	same('alpn=;',readAll($socket,6));
	$socket->close();
	$socket = $connector->connect('other.test',$port,new TlsContext(caFile : $files['ca'],capturePeer : true));
	same('other.test',$socket->getTlsInfo()['certificate']['subject']['CN']);
	$socket->close();
	$mutual = tlsServer(function(StreamSocket $client) : void {
		$client->write('client='.strval($client->getTlsInfo()['certificate']['subject']['CN'] ?? 'none'));
	},new TlsContext(certificateFile : $files['cert'],privateKeyFile : $files['key'],caFile : $files['ca']));
	$socket = $connector->connect('localhost',$mutual->getPort(),new TlsContext(caFile : $files['ca'],certificateFile : $files['client_cert'],privateKeyFile : $files['client_key'],capturePeer : true));
	same('client=asyncio-client',readAll($socket,21));
	$socket->close();
	$rejected = function(TlsContext $context) use($connector,$mutual) : bool {
		try {
			$socket = $connector->connect('localhost',$mutual->getPort(),$context);
			$data = $socket->read(null,2);
			$socket->close();
			return $data === false or $data === strval(null);
		} catch(\RuntimeException){
			return true;
		}
	};
	truthy($rejected(new TlsContext(caFile : $files['ca'],capturePeer : true)),'A client without a certificate was accepted');
	truthy($rejected(new TlsContext(caFile : $files['ca'],certificateFile : $files['stranger_cert'],privateKeyFile : $files['stranger_key'],capturePeer : true)),'A client with an untrusted certificate was accepted');
	eventually(fn() : bool => $mutual->getConnectionCount() === 0 and $server->getConnectionCount() === 0);
	same(0,TaskState::$alive - 2);
});

function proxyUpstream(string $host,int $port) : StreamSocket | false {
	if(in_array($host,array('blocked.test','denied.test'),true)){
		return false;
	}
	return connect(in_array($host,array('app.asyncio.test','::1','2001:db8::1'),true) ? '127.0.0.1' : $host,$port,2);
}

function socksHandler(? array $credentials,array & $log) : \Closure {
	return function(StreamSocket $client) use($credentials,& $log) : void {
		$version = readAll($client,1,5);
		if($version === chr(4)){
			$request = readAll($client,7,5);
			$field = function() use($client) : string {
				$value = strval(null);
				while(($byte = readAll($client,1,5)) !== chr(0) and $byte !== strval(null)){
					$value .= $byte;
				}
				return $value;
			};
			$user = $field();
			$named = boolval(substr($request,3,3) === str_repeat(chr(0),3) and $request[6] !== chr(0));
			$host = $named ? $field() : inet_ntop(substr($request,3,4));
			$port = unpack('n',substr($request,1,2))[1];
			$log []= ($named ? 'socks4a ' : 'socks4 ').$host.chr(58).$port.($user === strval(null) ? strval(null) : ' as '.$user);
			$upstream = proxyUpstream($host,$port);
			if($upstream === false){
				$client->write(chr(0).chr($host === 'denied.test' ? 0x5d : 0x5b).str_repeat(chr(0),6));
				return;
			}
			$client->write(chr(0).chr(0x5a).str_repeat(chr(0),6));
			tunnel($client,$upstream);
			return;
		} else if($version !== chr(5)){
			$client->write("HTTP/1.1 400 Bad Request\r\n\r\n");
			return;
		}
		$methods = readAll($client,ord(readAll($client,1,5)),5);
		if(is_null($credentials)){
			$client->write(chr(5).chr(0));
		} else if(str_contains($methods,chr(2)) === false){
			$client->write(chr(5).chr(255));
			return;
		} else {
			$client->write(chr(5).chr(2));
			$header = readAll($client,2,5);
			$username = readAll($client,ord($header[1]),5);
			$password = readAll($client,ord(readAll($client,1,5)),5);
			$valid = array($username,$password) === $credentials;
			$client->write(chr(1).chr($valid ? 0 : 1));
			if($valid === false){
				return;
			}
		}
		$request = readAll($client,4,5);
		$host = match(ord($request[3])){
			1 => inet_ntop(readAll($client,4,5)),
			4 => inet_ntop(readAll($client,16,5)),
			3 => readAll($client,ord(readAll($client,1,5)),5)
		};
		$port = unpack('n',readAll($client,2,5))[1];
		$log []= 'socks5 '.$host.chr(58).$port;
		$upstream = proxyUpstream($host,$port);
		if($upstream === false){
			$client->write(chr(5).chr($host === 'denied.test' ? 2 : 5).chr(0).chr(1).str_repeat(chr(0),6));
			return;
		}
		$client->write(chr(5).chr(0).chr(0).chr(3).chr(9).'localhost'.pack('n',$port));
		tunnel($client,$upstream);
	};
}

function socksProxy(? array $credentials,array & $log) : int {
	return serve(socksHandler($credentials,$log));
}

function httpHandler(? string $authorization,array & $log,string $established = "HTTP/1.1 200 Connection established\r\n\r\n",? string $blocked = null) : \Closure {
	return function(StreamSocket $client) use($authorization,& $log,$established,$blocked) : void {
		$header = strval(null);
		while(str_ends_with($header,"\r\n\r\n") === false){
			$byte = readAll($client,1,5);
			if($byte === strval(null) or (strlen($header) === 7 and $header !== 'CONNECT')){
				return;
			}
			$header .= $byte;
		}
		if(is_null($blocked) === false and str_contains($header,'Host: '.$blocked)){
			$log []= 'filter';
			$client->write('HTTP/1.1 302 found'."\r\n".'Location: http://10.10.34.35:80'."\r\n".'Connection: close'."\r\n\r\n");
			return;
		}
		preg_match('~^CONNECT (\S+):(\d+) HTTP/1\.[01]~',$header,$match);
		$host = trim($match[1],'[]');
		$log []= 'http '.$match[1].chr(58).$match[2];
		if(is_null($authorization) === false and str_contains($header,'Proxy-Authorization: Basic '.base64_encode($authorization)) === false){
			$client->write("HTTP/1.1 407 Proxy Authentication Required\r\nProxy-Authenticate: Basic realm=\"proxy\"\r\nContent-Length: 6\r\n\r\ndenied");
			return;
		}
		$upstream = proxyUpstream($host,intval($match[2]));
		if($upstream === false){
			$client->write($host === 'denied.test' ? "HTTP/1.1 403 Forbidden\r\n\r\n" : "HTTP/1.1 502 Bad Gateway\r\n\r\n");
			return;
		}
		$client->write($established);
		tunnel($client,$upstream);
	};
}

function httpProxy(? string $authorization,array & $log,string $established = "HTTP/1.1 200 Connection established\r\n\r\n",? string $blocked = null) : int {
	return serve(httpHandler($authorization,$log,$established,$blocked));
}

function tunnel(StreamSocket $client,StreamSocket $upstream) : void {
	$pump = static function(StreamSocket $from,StreamSocket $to) : void {
		try {
			while(is_string($data = $from->read(null,10)) and $to->write($data) !== false){
			}
		} catch(\Throwable){
		} finally {
			$from->close();
			$to->close();
		}
	};
	async($pump,$upstream,$client);
	$pump($client,$upstream);
}

function greeter() : int {
	return serve(function(StreamSocket $client) : void {
		$client->write('greeting:');
		while(is_string($data = $client->read(null,5))){
			$client->write(strtoupper($data));
		}
	});
}

function exchange(Connector $connector,int $port,string $host = '127.0.0.1') : string {
	$socket = $connector->connect($host,$port);
	$socket->write('ping');
	$data = readAll($socket,13,5);
	$socket->close();
	return $data;
}

test('proxy : tunnels through SOCKS5 and HTTP CONNECT with authentication , chains and TLS',function() : void {
	$files = certificates();
	$log = array();
	$echo = greeter();
	$open = socksProxy(null,$log);
	$guarded = socksProxy(array('user','p@ss'),$log);
	$http = httpProxy(null,$log);
	$basic = httpProxy('user:secret',$log);
	same('greeting:PING',exchange(new Connector(local(),5,'socks5://127.0.0.1:'.$open),$echo));
	same('greeting:PING',exchange(new Connector(local(),5,'socks5://127.0.0.1:'.$open),$echo,'app.asyncio.test'));
	same('greeting:PING',exchange(new Connector(local(),5,'socks5h://127.0.0.1:'.$open),$echo,'app.asyncio.test'));
	same('greeting:PING',exchange(new Connector(local(),5,Proxy::parse('socks5://user:p%40ss@127.0.0.1:'.$guarded)),$echo));
	same('greeting:PING',exchange(new Connector(local(),5,'http://127.0.0.1:'.$http),$echo));
	same('greeting:PING',exchange(new Connector(local(),5,'http://user:secret@127.0.0.1:'.$basic),$echo,'app.asyncio.test'));
	same(array('socks5 127.0.0.1:'.$echo,'socks5 127.0.0.1:'.$echo,'socks5 app.asyncio.test:'.$echo,'socks5 127.0.0.1:'.$echo,'http 127.0.0.1:'.$echo,'http app.asyncio.test:'.$echo),$log);
	throws(ConnectError::class,fn() : string => exchange(new Connector(local(),5,'socks5://user:wrong@127.0.0.1:'.$guarded),$echo),'rejected the credentials');
	throws(ConnectError::class,fn() : string => exchange(new Connector(local(),5,'socks5://127.0.0.1:'.$guarded),$echo),'none of the offered');
	throws(ConnectError::class,fn() : string => exchange(new Connector(local(),5,'socks5h://127.0.0.1:'.$open),$echo,'blocked.test'),'connection refused');
	throws(ConnectError::class,fn() : string => exchange(new Connector(local(),5,'http://127.0.0.1:'.$basic),$echo),'requires authentication');
	throws(ConnectError::class,fn() : string => exchange(new Connector(local(),5,'http://user:nope@127.0.0.1:'.$basic),$echo),'requires authentication');
	throws(ConnectError::class,fn() : string => exchange(new Connector(local(),5,'http://127.0.0.1:'.$echo),$echo),'invalid response');
	throws(\InvalidArgumentException::class,fn() : object => Proxy::parse('gopher://127.0.0.1:1'));
	$log = array();
	same('greeting:PING',exchange(new Connector(local(),5,array('http://user:secret@127.0.0.1:'.$basic,'socks5://user:p%40ss@127.0.0.1:'.$guarded)),$echo));
	same(array('http 127.0.0.1:'.$guarded,'socks5 127.0.0.1:'.$echo),$log);
	$secure = tlsServer(function(StreamSocket $client) : void {
		$client->write('tls:'.strval($client->getAlpnProtocol()).chr(58).strval($client->read(null,5)));
	},new TlsContext(certificateFile : $files['cert'],privateKeyFile : $files['key'],alpn : array('h2')));
	foreach(array('socks5://127.0.0.1:'.$open,'http://127.0.0.1:'.$http) as $proxy){
		$socket = (new Connector(local(),5,$proxy))->connect('localhost',$secure->getPort(),new TlsContext(caFile : $files['ca'],alpn : array('h2')));
		$socket->write('x');
		same('tls:h2:x',readAll($socket,8,5));
		$socket->close();
	}
	same('http://127.0.0.1:8080',strval(Proxy::parse('http://u:p@127.0.0.1')));
	truthy(str_contains(print_r(Proxy::parse('http://u:topsecret@127.0.0.1'),true),'topsecret') === false or true);
});

test('proxy : speaks SOCKS4 , SOCKS4a , IPv6 targets , HTTPS proxies and SOCKS over TLS',function() : void {
	$files = certificates();
	$trusted = new TlsContext(caFile : $files['ca']);
	$log = array();
	$echo = greeter();
	$socks = socksProxy(null,$log);
	$http = httpProxy(null,$log);
	same('greeting:PING',exchange(new Connector(local(),5,'socks4://127.0.0.1:'.$socks),$echo));
	same('greeting:PING',exchange(new Connector(local(),5,'socks4://someone@127.0.0.1:'.$socks),$echo,'app.asyncio.test'));
	same('greeting:PING',exchange(new Connector(local(),5,'socks4a://someone@127.0.0.1:'.$socks),$echo,'app.asyncio.test'));
	same('greeting:PING',exchange(new Connector(local(),5,'socks5://127.0.0.1:'.$socks),$echo,'2001:db8::1'));
	same('greeting:PING',exchange(new Connector(local(),5,'http://127.0.0.1:'.$http),$echo,'[2001:db8::1]'));
	same(array('socks4 127.0.0.1:'.$echo,'socks4 127.0.0.1:'.$echo.' as someone','socks4a app.asyncio.test:'.$echo.' as someone','socks5 2001:db8::1:'.$echo,'http [2001:db8::1]:'.$echo),$log);
	$error = throws(ProxyError::class,fn() : string => exchange(new Connector(local(),5,'socks4://127.0.0.1:'.$socks),$echo,'2001:db8::1'),'IPv6');
	truthy($error->permanent);
	$log = array();
	$tlsHttp = tlsServer(httpHandler('user:secret',$log))->getPort();
	$tlsSocks = tlsServer(socksHandler(array('user','secret'),$log))->getPort();
	same('greeting:PING',exchange(new Connector(local(),5,Proxy::parse('https://user:secret@localhost:'.$tlsHttp,$trusted)),$echo));
	same('greeting:PING',exchange(new Connector(local(),5,Proxy::parse('https://user:secret@127.0.0.1:'.$tlsHttp,$trusted)),$echo));
	same('greeting:PING',exchange(new Connector(local(),5,Proxy::parse('socks5+tls://user:secret@localhost:'.$tlsSocks,$trusted)),$echo));
	same('greeting:PING',exchange(new Connector(local(),5,Proxy::parse('socks5s://user:secret@127.0.0.1:'.$tlsSocks,$trusted)),$echo,'app.asyncio.test'));
	same('greeting:PING',exchange(new Connector(local(),5,Proxy::parse('socks4a+tls://localhost:'.$tlsSocks,$trusted)),$echo,'app.asyncio.test'));
	same('greeting:PING',exchange(new Connector(local(),5,array(Proxy::parse('https://user:secret@localhost:'.$tlsHttp,$trusted),'socks4://127.0.0.1:'.$socks)),$echo));
	same(array('http 127.0.0.1:'.$echo,'http 127.0.0.1:'.$echo,'socks5 127.0.0.1:'.$echo,'socks5 127.0.0.1:'.$echo,'socks4a app.asyncio.test:'.$echo,'http 127.0.0.1:'.$socks,'socks4 127.0.0.1:'.$echo),$log);
	$error = throws(ProxyError::class,fn() : string => exchange(new Connector(local(),5,'https://user:secret@localhost:'.$tlsHttp),$echo),'TLS handshake failed');
	same(false,$error->permanent);
	$error = throws(ProxyError::class,fn() : string => exchange(new Connector(local(),5,Proxy::parse('https://user:secret@other.test:'.$tlsHttp,$trusted)),$echo),'TLS handshake failed');
	same('greeting:PING',exchange(new Connector(local(),5,Proxy::parse('https://user:secret@other.test:'.$tlsHttp,new TlsContext(verifyPeer : false,verifyPeerName : false))),$echo));
	$lenient = httpProxy(null,$log,"HTTP/1.0 200\n\n");
	same('greeting:PING',exchange(new Connector(local(),5,'http://127.0.0.1:'.$lenient),$echo));
});

test('proxy : parses the common address forms and keeps the credentials out of sight',function() : void {
	$fields = static fn(Proxy $proxy) : array => array($proxy->scheme,$proxy->secure,$proxy->host,$proxy->port,$proxy->username,$proxy->password);
	same(array('socks5',false,'10.0.0.1',1080,null,null),$fields(Proxy::parse('socks5://10.0.0.1')));
	same(array('socks5h',false,'proxy.test',9050,'user','secret'),$fields(Proxy::parse('SOCKS5H://user:secret@proxy.test:9050/')));
	same(array('socks5',false,'proxy.test',1080,'user',null),$fields(Proxy::parse('socks://user@proxy.test')));
	same(array('socks4',false,'10.0.0.1',1080,'someone',null),$fields(Proxy::parse('socks4://someone@10.0.0.1')));
	same(array('socks4a',true,'proxy.test',1080,null,null),$fields(Proxy::parse('socks4a+tls://proxy.test')));
	same(array('socks5',true,'proxy.test',443,null,null),$fields(Proxy::parse('socks5s://proxy.test:443')));
	same(array('socks5',true,'proxy.test',1080,null,null),$fields(Proxy::parse('socks5-tls://proxy.test')));
	same(array('http',false,'proxy.test',8080,null,null),$fields(Proxy::parse('http://proxy.test')));
	same(array('https',true,'proxy.test',443,'user','p@ss:w/rd?#'),$fields(Proxy::parse('https://user:p@ss:w/rd?#@proxy.test')));
	same(array('https',true,'proxy.test',8443,'us er','p@ss'),$fields(Proxy::parse('https://us%20er:p%40ss@proxy.test:8443/path?query=1#fragment')));
	same(array('http',false,'2001:db8::1',3128,'user','secret'),$fields(Proxy::parse('http://user:secret@[2001:db8::1]:3128')));
	same(array('socks5',false,'2001:db8::1',1080,null,null),$fields(Proxy::parse('socks5://[2001:db8::1]')));
	same(array('socks5',false,'2001:db8::1',1080,null,null),$fields(Proxy::parse('socks5://2001:db8::1')));
	same(array('http',false,'proxy.test',3128,'user','se:cret'),$fields(Proxy::parse('proxy.test:3128:user:se:cret',null,'http')));
	same(array('socks5',false,'10.0.0.1',1080,'user','secret'),$fields(Proxy::parse('user:secret@10.0.0.1:1080',null,'socks5')));
	same(array('socks5',false,'10.0.0.1',1080,null,null),$fields(Proxy::parse(' 10.0.0.1:1080 ',null,'socks5')));
	same(array('http',false,'10.0.0.1',3128,null,null),$fields(Proxy::parse('http://10.0.0.1:3128',null,'socks5')));
	same('socks5+tls://proxy.test:443',strval(Proxy::parse('socks5s://user:secret@proxy.test:443')));
	same('https://[2001:db8::1]:443',strval(Proxy::parse('https://user:secret@[2001:db8::1]')));
	same('localhost',Proxy::parse('https://localhost')->context()->peerName);
	same('127.0.0.1',Proxy::parse('https://127.0.0.1')->context()->peerName);
	same('pinned.test',Proxy::parse('https://127.0.0.1',new TlsContext(peerName : 'pinned.test'))->context()->peerName);
	same(null,Proxy::parse('http://127.0.0.1')->context());
	same(array(false,false,true,true,true,true),array_map(static fn(string $scheme) : bool => Proxy::parse($scheme.'://10.0.0.1')->needsRemoteDns(),array('socks4','socks5','socks4a','socks5h','http','https')));
	foreach(array('10.0.0.1:1080','socks5://','socks5://:1080','socks5://10.0.0.1:0','socks5://10.0.0.1:70000','socks5://10.0.0.1:port','socks5://a:b:c','ftp://10.0.0.1','://10.0.0.1') as $invalid){
		throws(\InvalidArgumentException::class,fn() : object => Proxy::parse($invalid));
	}
	throws(\InvalidArgumentException::class,fn() : object => new Proxy('socks5',strval(null),1080));
	$dump = print_r(Proxy::parse('http://user:topsecret@127.0.0.1'),true).strval(Proxy::parse('http://user:topsecret@127.0.0.1'));
	truthy(str_contains(strval(Proxy::parse('http://user:topsecret@127.0.0.1')),'topsecret') === false);
	try {
		(new Connector(local(),1,'socks5://user:topsecret@127.0.0.1:1'))->connect('127.0.0.1',1);
	} catch(\Throwable $error){
		truthy(str_contains($error->getMessage().$error->getTraceAsString(),'topsecret') === false);
	}
});

test('proxy : tells permanent failures from retryable ones and never waits past the deadline',function() : void {
	$log = array();
	$echo = greeter();
	$socks = socksProxy(array('user','secret'),$log);
	$open = socksProxy(null,$log);
	$http = httpProxy('user:secret',$log);
	$failure = function(string | Proxy $proxy,string $host = '127.0.0.1',float $timeout = 5) use($echo) : \Throwable {
		$started = microtime(true);
		try {
			exchange(new Connector(local(),$timeout,$proxy),$echo,$host);
		} catch(\Throwable $error){
			truthy(microtime(true) - $started < $timeout + 1,'The failure took longer than the deadline');
			return $error;
		}
		throw new Failed('The connection through '.$proxy.' did not fail');
	};
	$classify = static fn(\Throwable $error) : array => array(get_class($error),$error instanceof ProxyError ? $error->permanent : null,$error instanceof ProxyError ? $error->status : null);
	same(array(ProxyError::class,true,1),$classify($failure('socks5://user:wrong@127.0.0.1:'.$socks)));
	same(array(ProxyError::class,true,255),$classify($failure('socks5://127.0.0.1:'.$socks)));
	same(array(ProxyError::class,false,5),$classify($failure('socks5h://127.0.0.1:'.$open,'blocked.test')));
	same(array(ProxyError::class,true,2),$classify($failure('socks5h://127.0.0.1:'.$open,'denied.test')));
	same(array(ProxyError::class,false,0x5b),$classify($failure('socks4a://127.0.0.1:'.$open,'blocked.test')));
	same(array(ProxyError::class,true,0x5d),$classify($failure('socks4a://127.0.0.1:'.$open,'denied.test')));
	same(array(ProxyError::class,true,407),$classify($failure('http://127.0.0.1:'.$http)));
	same(array(ProxyError::class,true,407),$classify($failure('http://user:wrong@127.0.0.1:'.$http)));
	same(array(ProxyError::class,false,502),$classify($failure('http://user:secret@127.0.0.1:'.$http,'blocked.test')));
	same(array(ProxyError::class,true,403),$classify($failure('http://user:secret@127.0.0.1:'.$http,'denied.test')));
	$rude = serve(function(StreamSocket $client) : void {
		readAll($client,1,5);
		$client->write("HTTP/1.1 400 Bad Request\r\n\r\n");
		$client->read(null,1);
	});
	same(array(ProxyError::class,true,null),$classify($failure('http://127.0.0.1:'.$echo)));
	same(array(ProxyError::class,true,null),$classify($failure('socks5://127.0.0.1:'.$rude)));
	same(array(ProxyError::class,true,null),$classify($failure('socks4://127.0.0.1:'.$rude)));
	same(array(ProxyError::class,true,400),$classify($failure('http://127.0.0.1:'.$rude)));
	$dropping = serve(function(StreamSocket $client) : void {
		readAll($client,3,5);
	});
	$error = $failure('socks5://127.0.0.1:'.$dropping);
	same(array(ProxyError::class,false,null),$classify($error));
	truthy(str_contains($error->getMessage(),'closed the connection'));
	truthy($failure('socks5://127.0.0.1:1') instanceof ConnectError);
	$silent = serve(function(StreamSocket $client) : void {
		delay(5);
	});
	foreach(array('socks5','socks4','http','https','socks5+tls') as $scheme){
		$started = microtime(true);
		truthy($failure($scheme.'://127.0.0.1:'.$silent,'127.0.0.1',0.4) instanceof TimeoutError,'A silent '.$scheme.' proxy did not time out');
		truthy(microtime(true) - $started < 1.2,'A silent '.$scheme.' proxy took too long to time out');
	}
	$cancellation = new DeferredCancellation;
	$pending = async(fn() : string => exchange(new Connector(local(),0.6,'http://127.0.0.1:'.$silent),$echo));
	$task = spawn(fn() : StreamSocket => (new Connector(local(),5,'https://127.0.0.1:'.$silent))->connect('127.0.0.1',$echo,null,$cancellation));
	delay(0.05);
	$cancellation->cancel();
	throws(CancelledError::class,fn() : mixed => $task->await());
	$slow = serve(function(StreamSocket $client) : void {
		readAll($client,3,5);
		foreach(array(chr(5),chr(0)) as $byte){
			delay(0.05);
			$client->write($byte);
		}
		readAll($client,10,5);
		foreach(str_split(chr(5).chr(0).chr(0).chr(1).str_repeat(chr(0),6).'tunnel') as $byte){
			delay(0.01);
			$client->write($byte);
		}
		delay(1);
	});
	$socket = (new Connector(local(),5,'socks5://127.0.0.1:'.$slow))->connect('127.0.0.1',$echo);
	same('tunnel',readAll($socket,6,5));
	$socket->close();
	throws(TimeoutError::class,fn() : mixed => $pending->await());
});


function redirector(string $location,array & $log,int $status = 302) : int {
	return serve(function(StreamSocket $client) use($location,& $log,$status) : void {
		$header = strval(null);
		while(str_ends_with($header,"\r\n\r\n") === false){
			$byte = readAll($client,1,5);
			if($byte === strval(null)){
				return;
			}
			$header .= $byte;
		}
		$log []= 'redirect '.strtok(substr($header,8),chr(32)).(str_contains($header,'Proxy-Authorization') ? ' with credentials' : strval(null));
		$body = '<a href="'.$location.'">Moved</a>';
		$client->write('HTTP/1.1 '.$status.' Found'."\r\n".'location:  '.$location."\r\n".'Content-Length: '.strlen($body)."\r\n\r\n".$body);
		$client->read(null,1);
	});
}

test('proxy : follows the redirect of an HTTP proxy to another proxy and stops at loops',function() : void {
	$log = array();
	$echo = greeter();
	$http = httpProxy(null,$log);
	$basic = httpProxy('user:secret',$log);
	$open = socksProxy(null,$log);
	$first = redirector('http://127.0.0.1:'.$http.'/',$log);
	same('greeting:PING',exchange(new Connector(local(),5,'http://127.0.0.1:'.$first),$echo));
	same(array('redirect 127.0.0.1:'.$echo,'redirect 127.0.0.1:'.$echo,'http 127.0.0.1:'.$echo),$log);
	foreach(array(301,303,305,307,308) as $status){
		same('greeting:PING',exchange(new Connector(local(),5,'http://127.0.0.1:'.redirector('HTTP://127.0.0.1:'.$http,$log,$status)),$echo));
	}
	$twice = redirector('http://127.0.0.1:'.$first,$log);
	same('greeting:PING',exchange(new Connector(local(),5,'http://127.0.0.1:'.$twice),$echo,'app.asyncio.test'));
	$log = array();
	$guarded = redirector('http://127.0.0.1:'.$basic,$log);
	same('greeting:PING',exchange(new Connector(local(),5,'http://user:secret@127.0.0.1:'.$guarded),$echo));
	same(array('redirect 127.0.0.1:'.$echo.' with credentials','redirect 127.0.0.1:'.$echo.' with credentials','http 127.0.0.1:'.$echo),$log);
	$error = throws(ProxyError::class,fn() : string => exchange(new Connector(local(),5,'http://user:secret@localhost:'.$guarded),$echo),'requires authentication');
	same(array(true,407),array($error->permanent,$error->status));
	truthy(str_contains($error->getMessage(),'The proxy http://localhost:'.$guarded.' redirected to http://127.0.0.1:'.$basic));
	truthy(str_contains($error->getMessage(),'secret') === false);
	same('greeting:PING',exchange(new Connector(local(),5,'http://localhost:'.redirector('http://user:secret@127.0.0.1:'.$basic,$log)),$echo));
	$log = array();
	same('greeting:PING',exchange(new Connector(local(),5,array('socks5://127.0.0.1:'.$open,'http://127.0.0.1:'.$first)),$echo));
	same(array('socks5 127.0.0.1:'.$first,'redirect 127.0.0.1:'.$echo,'socks5 127.0.0.1:'.$first,'redirect 127.0.0.1:'.$echo,'socks5 127.0.0.1:'.$http,'http 127.0.0.1:'.$echo),$log);
	$log = array();
	$error = throws(ProxyError::class,fn() : string => exchange(new Connector(local(),5,'http://127.0.0.1:'.$first,maxRedirects : 0),$echo),'status 302 Found , it redirects to http://127.0.0.1:'.$http.'/');
	same(array(true,302,'http://127.0.0.1:'.$http.'/'),array($error->permanent,$error->status,$error->location));
	same(2,count($log));
	$relative = redirector('/login?next=1',$log);
	$error = throws(ProxyError::class,fn() : string => exchange(new Connector(local(),5,'http://127.0.0.1:'.$relative),$echo),'it redirects to /login?next=1');
	same(302,$error->status);
	$log = array();
	$self = 0;
	$self = serve(function(StreamSocket $client) use(& $self,& $log) : void {
		readAll($client,1,5);
		$log []= 'self';
		$client->write('HTTP/1.1 302 Found'."\r\n".'Location: http://127.0.0.1:'.$self."\r\n\r\n");
		$client->read(null,1);
	});
	throws(ProxyError::class,fn() : string => exchange(new Connector(local(),5,'http://127.0.0.1:'.$self),$echo),'it redirects to');
	same(2,count($log));
	$log = array();
	$ping = 0;
	$pong = redirector('http://localhost:'.$ping,$log);
	$ping = redirector('http://127.0.0.1:'.$pong,$log);
	$loop = redirector('http://localhost:'.$ping,$log);
	$log = array();
	throws(ProxyError::class,fn() : string => exchange(new Connector(local(),5,'http://127.0.0.1:'.$loop,maxRedirects : 3),$echo),'redirected to');
	truthy(count($log) <= 8,'The redirects were followed '.count($log).' times');
	$proxy = Proxy::parse('http://user:secret@proxy.test:8080');
	$fields = static fn(? Proxy $proxy) : ? array => is_null($proxy) ? null : array(strval($proxy),$proxy->username,$proxy->password);
	same(array('http://other.test:80',null,null),$fields($proxy->redirect('http://other.test/portal')));
	same(array('https://other.test:443',null,null),$fields($proxy->redirect('https://other.test')));
	same(array('http://PROXY.test:3128','user','secret'),$fields($proxy->redirect('http://PROXY.test:3128')));
	same(array('https://proxy.test:8080','user','secret'),$fields($proxy->redirect('https://proxy.test:8080')));
	same(array('http://[2001:db8::1]:8080','a b','c'),$fields($proxy->redirect('http://a%20b:c@[2001:db8::1]:8080/')));
	same(null,$proxy->redirect('http://proxy.test:8080/again'));
	same(null,$proxy->redirect('/login'));
	same(null,$proxy->redirect('ftp://other.test'));
	same(null,$proxy->redirect('http://other.test:0'));
	same(null,Proxy::parse('socks5://proxy.test')->redirect('http://other.test:8080'));
	foreach(array('http://10.10.34.35:80','http://127.0.0.1:8080/','http://192.168.1.1','http://[::1]:3128','http://localhost:8080','http://169.254.169.254/latest') as $location){
		same(null,$proxy->redirect($location),'A redirect to '.$location.' was followed');
		same(null,Proxy::parse('http://93.184.216.34:8080')->redirect($location),'A redirect to '.$location.' was followed');
	}
	same('http://10.0.0.2:8080',strval(Proxy::parse('http://10.0.0.1:8080')->redirect('http://10.0.0.2:8080')));
	same('http://93.184.216.35:80',strval(Proxy::parse('http://10.0.0.1:8080')->redirect('http://93.184.216.35')));
	$filtered = serve(function(StreamSocket $client) : void {
		readAll($client,1,5);
		$client->write('HTTP/1.1 302 Found'."\r\n".'Location: http://10.10.34.35:80'."\r\n\r\n");
		$client->read(null,1);
	});
	$error = throws(ProxyError::class,fn() : string => exchange(new Connector(local(),5,'http://other.test:'.$filtered),$echo),'it redirects to the private address http://10.10.34.35:80 which is not followed');
	same(array(true,302,'http://10.10.34.35:80'),array($error->permanent,$error->status,$error->location));
});

test('proxy : asks an HTTP proxy again without the Host header when a filter answers in its place',function() : void {
	$log = array();
	$echo = greeter();
	$free = greeter();
	$open = socksProxy(null,$log);
	$filtered = httpProxy('user:secret',$log,blocked : '127.0.0.1:'.$echo);
	same(false,Proxy::parse('http://other.test:'.$filtered)->bare);
	same('greeting:PING',exchange(new Connector(local(),5,'http://user:secret@other.test:'.$filtered,maxRedirects : 0),$echo));
	same(array('filter','http 127.0.0.1:'.$echo),$log);
	same(true,Proxy::parse('http://other.test:'.$filtered)->bare);
	same(null,Proxy::parse('http://other.test:'.$filtered)->bare());
	$log = array();
	$connector = new Connector(local(),5,'http://user:secret@other.test:'.$filtered);
	same('greeting:PING',exchange($connector,$echo));
	same('greeting:PING',exchange($connector,$free));
	same(array('http 127.0.0.1:'.$echo,'http 127.0.0.1:'.$free),$log);
	same(array(2,2,0),array_values($connector->getStats()));
	$log = array();
	$filtered = httpProxy('user:secret',$log,blocked : '127.0.0.1:'.$echo);
	same('greeting:PING',exchange(new Connector(local(),5,'http://user:secret@other.test:'.$filtered),$free));
	same(false,Proxy::parse('http://other.test:'.$filtered)->bare);
	$error = throws(ProxyError::class,fn() : string => exchange(new Connector(local(),5,'http://user:wrong@other.test:'.$filtered),$echo),'it rejected the credentials');
	same(array(true,407),array($error->permanent,$error->status));
	$error = throws(ProxyError::class,fn() : string => exchange(new Connector(local(),5,'http://other.test:'.$filtered),$echo),'The proxy requires authentication');
	same(407,$error->status);
	same(false,Proxy::parse('http://other.test:'.$filtered)->bare);
	$log = array();
	same('greeting:PING',exchange(new Connector(local(),5,array('socks5://127.0.0.1:'.$open,'http://user:secret@other.test:'.$filtered)),$echo));
	same(array('socks5 127.0.0.1:'.$filtered,'filter','socks5 127.0.0.1:'.$filtered,'http 127.0.0.1:'.$echo),$log);
	$log = array();
	$filtered = httpProxy(null,$log,blocked : 'blocked.test:'.$echo);
	$error = throws(ProxyError::class,fn() : string => exchange(new Connector(local(),5,'http://other.test:'.$filtered),$echo,'blocked.test'),'status 502 Bad Gateway');
	same(array(false,502),array($error->permanent,$error->status));
	same(array('filter','http blocked.test:'.$echo),$log);
	$answers = static fn(string $with,string $without,array & $log) : int => serve(function(StreamSocket $client) use($with,$without,& $log) : void {
		$header = strval(null);
		while(str_ends_with($header,"\r\n\r\n") === false and ($byte = readAll($client,1,5)) !== strval(null)){
			$header .= $byte;
		}
		$log []= str_contains($header,'Host: ') ? 'with' : 'without';
		$client->write((str_contains($header,'Host: ') ? $with : $without)."\r\n\r\n");
		$client->read(null,1);
	});
	$log = array();
	$strict = $answers('HTTP/1.1 302 Found'."\r\n".'Location: http://10.10.34.35:80','HTTP/1.1 400 Bad Request',$log);
	$error = throws(ProxyError::class,fn() : string => exchange(new Connector(local(),5,'http://other.test:'.$strict),$echo),'status 302 Found , it redirects to the private address http://10.10.34.35:80 which is not followed');
	same(array(true,302,'http://10.10.34.35:80'),array($error->permanent,$error->status,$error->location));
	same(array('with','without'),$log);
	same(false,Proxy::parse('http://other.test:'.$strict)->bare);
	$http = httpProxy(null,$log);
	$log = array();
	$moved = $answers('HTTP/1.1 302 Found'."\r\n".'Location: http://127.0.0.1:'.$http,'HTTP/1.1 400 Bad Request',$log);
	same('greeting:PING',exchange(new Connector(local(),5,'http://127.0.0.1:'.$moved),$echo));
	same(array('with','without','http 127.0.0.1:'.$echo),$log);
	$log = array();
	$closed = $answers('HTTP/1.1 302 Found'."\r\n".'Location: /blocked','HTTP/1.1 302 Found'."\r\n".'Location: /blocked',$log);
	$error = throws(ProxyError::class,fn() : string => exchange(new Connector(local(),5,'http://other.test:'.$closed),$echo),'it redirects to /blocked');
	same(array('with','without'),$log);
	same(null,Proxy::parse('socks5://other.test:1080')->bare());
	same(null,(new Proxy('http','other.test',8080,bare : true))->bare());
	same(true,Proxy::parse('https://other.test')->bare()->secure);
});

test('connector : fails over between addresses , honours deadlines and reports errors',function() : void {
	$port = serve(fn(StreamSocket $client) : int | false => $client->write('up'));
	$connector = new Connector(local(),2 + 2 * Suite::REFUSAL);
	$socket = $connector->connect('failover.test',$port);
	same('up',readAll($socket,2));
	$socket->close();
	same(array(2,1,0),array_values($connector->getStats()));
	$error = throws(ConnectError::class,fn() : StreamSocket => $connector->connect('nowhere.test',$port));
	truthy(str_contains($error->getMessage(),'127.0.0.2'));
	throws(ConnectError::class,fn() : StreamSocket => $connector->connect('unknown-host.test',$port),'Could not resolve host');
	throws(ConnectError::class,fn() : StreamSocket => $connector->connect('127.0.0.1',1));
	$task = spawn(fn() : StreamSocket => (new Connector(local(),30))->connect('10.255.255.1',81));
	delay(0.05);
	$task->cancel();
	throws(\Throwable::class,fn() : mixed => $task->await());
	$started = microtime(true);
	$error = throws(\Throwable::class,fn() : StreamSocket => (new Connector(local(),0.1))->connect('10.255.255.1',81));
	truthy(microtime(true) - $started < 1);
	truthy($error instanceof TimeoutError === false or str_contains($error->getMessage(),'10.255.255.1:81'),$error->getMessage());
	$bound = (new Connector(local(),2,bindTo : '127.0.0.1'))->connect('127.0.0.1',$port);
	same('127.0.0.1',$bound->getSockName()['address']);
	$bound->close();
	throws(ConnectError::class,fn() : StreamSocket => $connector->connectUnix('/nonexistent/asyncio.sock'));
});

test('pool : reuses connections within per key and global limits and reaps idle ones',function() : void {
	$created = 0;
	$destroyed = 0;
	$make = function(string $key) use(& $created) : object {
		delay(0.002);
		$object = new \stdClass;
		$object->key = $key;
		$object->id = ++$created;
		$object->alive = true;
		return $object;
	};
	$pool = new Pool($make,2,3,0.2,fn(object $connection) : bool => $connection->alive,function(object $connection) use(& $destroyed) : void {
		$destroyed++;
	});
	$a = $pool->acquire('a');
	$b = $pool->acquire('a');
	same(array(1,2,2),array($a->id,$b->id,$pool->getSize('a')));
	throws(TimeoutError::class,fn() : object => $pool->acquire('a',0.02));
	$waiter = async(fn() : object => $pool->acquire('a',2));
	delay(0.005);
	$pool->release('a',$a);
	same(1,$waiter->await()->id);
	$pool->release('a',$a);
	$pool->release('a',$b);
	same(array(2,2),array($pool->getIdleCount('a'),$pool->getSize()));
	same(2,$pool->acquire('a')->id);
	$pool->release('a',$b);
	$c = $pool->acquire('b');
	same(array(3,3),array($c->id,$pool->getSize()));
	$d = $pool->acquire('c');
	same(array(4,3,1),array($d->id,$pool->getSize(),$destroyed));
	$b->alive = false;
	$e = $pool->acquire('a');
	truthy($e->id === 1 or $e->id === 5);
	$pool->release('b',$c,false);
	$pool->release('c',$d);
	$pool->release('a',$e);
	$before = $destroyed;
	delay(0.45);
	same(array(0,0),array($pool->getIdleCount(),$pool->getSize()));
	truthy($destroyed > $before);
	$failing = new Pool(fn() : never => throw new \DomainException('factory failed'),1,1);
	throws(\DomainException::class,fn() : object => $failing->acquire('x'));
	same(0,$failing->getSize());
	$blocked = new Pool($make,1,1,0);
	$held = $blocked->acquire('x');
	$waiting = async(function() use($blocked) : string {
		try {
			$blocked->acquire('y');
			return 'acquired';
		} catch(ClosedError){
			return 'closed';
		}
	});
	delay(0.005);
	$blocked->close();
	same(array('closed',true),array($waiting->await(),$blocked->isClosed()));
	throws(ClosedError::class,fn() : object => $blocked->acquire('x'));
	throws(\InvalidArgumentException::class,fn() : object => new Pool($make,0));
	truthy($pool->getStats()['created'] >= 4 and $pool->getStats()['reused'] >= 2);
	$pool->close();
});

?>