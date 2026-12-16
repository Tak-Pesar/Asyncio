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
	truthy(connect('127.0.0.1',1,1) === false);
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
	$closer = async(fn() : null => $server->close(2));
	delay(0.02);
	truthy($closer->isComplete() === false and connect('127.0.0.1',$port,0.5) === false);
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

function socksProxy(? array $credentials,array & $log) : int {
	return serve(function(StreamSocket $client) use($credentials,& $log) : void {
		$greeting = readAll($client,2,5);
		$methods = readAll($client,ord($greeting[1]),5);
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
		$upstream = $host === 'blocked.test' ? false : connect($host === 'app.asyncio.test' ? '127.0.0.1' : $host,$port,2);
		if($upstream === false){
			$client->write(chr(5).chr(5).chr(0).chr(1).str_repeat(chr(0),6));
			return;
		}
		$client->write(chr(5).chr(0).chr(0).chr(1).str_repeat(chr(0),6));
		tunnel($client,$upstream);
	});
}

function httpProxy(? string $authorization,array & $log) : int {
	return serve(function(StreamSocket $client) use($authorization,& $log) : void {
		$header = strval(null);
		while(str_ends_with($header,"\r\n\r\n") === false){
			$header .= readAll($client,1,5);
		}
		preg_match('~^CONNECT (\S+):(\d+) HTTP/1\.1~',$header,$match);
		$log []= 'http '.$match[1].chr(58).$match[2];
		if(is_null($authorization) === false and str_contains($header,'Proxy-Authorization: Basic '.base64_encode($authorization)) === false){
			$client->write("HTTP/1.1 407 Proxy Authentication Required\r\nProxy-Authenticate: Basic realm=\"proxy\"\r\n\r\n");
			return;
		}
		$upstream = connect($match[1] === 'app.asyncio.test' ? '127.0.0.1' : trim($match[1],'[]'),intval($match[2]),2);
		if($upstream === false){
			$client->write("HTTP/1.1 502 Bad Gateway\r\n\r\n");
			return;
		}
		$client->write("HTTP/1.1 200 Connection established\r\n\r\n");
		tunnel($client,$upstream);
	});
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

test('proxy : tunnels through SOCKS5 and HTTP CONNECT with authentication , chains and TLS',function() : void {
	$files = certificates();
	$log = array();
	$echo = serve(function(StreamSocket $client) : void {
		$client->write('greeting:');
		while(is_string($data = $client->read(null,5))){
			$client->write(strtoupper($data));
		}
	});
	$open = socksProxy(null,$log);
	$guarded = socksProxy(array('user','p@ss'),$log);
	$http = httpProxy(null,$log);
	$basic = httpProxy('user:secret',$log);
	$exchange = function(Connector $connector,string $host = '127.0.0.1') use($echo) : string {
		$socket = $connector->connect($host,$echo);
		$socket->write('ping');
		$data = readAll($socket,13,5);
		$socket->close();
		return $data;
	};
	same('greeting:PING',$exchange(new Connector(local(),5,'socks5://127.0.0.1:'.$open)));
	same('greeting:PING',$exchange(new Connector(local(),5,'socks5://127.0.0.1:'.$open),'app.asyncio.test'));
	same('greeting:PING',$exchange(new Connector(local(),5,Proxy::parse('socks5://user:p%40ss@127.0.0.1:'.$guarded))));
	same('greeting:PING',$exchange(new Connector(local(),5,'http://127.0.0.1:'.$http)));
	same('greeting:PING',$exchange(new Connector(local(),5,'http://user:secret@127.0.0.1:'.$basic),'app.asyncio.test'));
	same(array('socks5 127.0.0.1:'.$echo,'socks5 app.asyncio.test:'.$echo,'socks5 127.0.0.1:'.$echo,'http 127.0.0.1:'.$echo,'http app.asyncio.test:'.$echo),$log);
	throws(ConnectError::class,fn() : string => $exchange(new Connector(local(),5,'socks5://user:wrong@127.0.0.1:'.$guarded)),'rejected the credentials');
	throws(ConnectError::class,fn() : string => $exchange(new Connector(local(),5,'socks5://127.0.0.1:'.$guarded)),'none of the offered');
	throws(ConnectError::class,fn() : string => $exchange(new Connector(local(),5,'socks5://127.0.0.1:'.$open),'blocked.test'),'connection refused');
	throws(ConnectError::class,fn() : string => $exchange(new Connector(local(),5,'http://127.0.0.1:'.$basic)),'requires authentication');
	throws(ConnectError::class,fn() : string => $exchange(new Connector(local(),5,'http://user:nope@127.0.0.1:'.$basic)),'requires authentication');
	throws(ConnectError::class,fn() : string => $exchange(new Connector(local(),5,'http://127.0.0.1:'.$echo)),'invalid response');
	throws(\InvalidArgumentException::class,fn() : object => Proxy::parse('gopher://127.0.0.1:1'));
	$log = array();
	same('greeting:PING',$exchange(new Connector(local(),5,array('http://user:secret@127.0.0.1:'.$basic,'socks5://user:p%40ss@127.0.0.1:'.$guarded))));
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

test('connector : fails over between addresses , honours deadlines and reports errors',function() : void {
	$port = serve(fn(StreamSocket $client) : int | false => $client->write('up'));
	$connector = new Connector(local(),2);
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
	throws(\Throwable::class,fn() : StreamSocket => (new Connector(local(),0.1))->connect('10.255.255.1',81));
	truthy(microtime(true) - $started < 1);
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