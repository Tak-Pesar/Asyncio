<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Tests;

use Tak\Asyncio\TaskState;

use Tak\Asyncio\Dns\Dnssec;

use Tak\Asyncio\Dns\Record;

use Tak\Asyncio\Dns\Message;

use Tak\Asyncio\Dns\Resolver;

use Tak\Asyncio\Dns\DnsError;

use Tak\Asyncio\Http\Request;

use Tak\Asyncio\Http\Response;

use Tak\Asyncio\Http\Server as HttpServer;

use Tak\Asyncio\Socket\Server;

use Tak\Asyncio\Socket\TlsContext;

use Tak\Asyncio\Socket\Connection;

use Tak\Asyncio\Socket\StreamSocket;

use function Tak\Asyncio\all;

use function Tak\Asyncio\async;

use function Tak\Asyncio\await;

use function Tak\Asyncio\delay;

use function Tak\Asyncio\spawn;

use function Tak\Asyncio\Socket\listen;

use function Tak\Asyncio\Socket\bindUdp;

use function Tak\Asyncio\Socket\resolve;

function nameserver(callable $handler,? TlsContext $tls = null) : int {
	for($attempt = 0;$attempt < 20;$attempt++){
		$udp = bindUdp('127.0.0.1',0);
		$port = $udp->getSockName()['port'];
		try {
			$tcp = Server::listen('127.0.0.1',$port,$tls);
		} catch(\Throwable){
			$udp->close();
			continue;
		}
		Suite::$servers []= $udp;
		Suite::$servers []= $tcp;
		$respond = static function(string $wire,string $transport) use($handler) : ? string {
			$query = Message::decode($wire);
			$response = $handler($query,$transport);
			if($response instanceof Message){
				return $response->encode($transport === 'udp' ? ($query->edns['size'] ?? 512) : 0);
			}
			return $response;
		};
		async(static function() use($udp,$respond) : void {
			try {
				while($packet = $udp->receiveFrom()){
					$answer = $respond($packet[0],'udp');
					is_null($answer) || $udp->sendTo($answer,$packet[1],$packet[2]);
				}
			} catch(\Throwable){
			}
		});
		$tcp->start(static function(StreamSocket $client) use($respond) : void {
			$connection = new Connection($client,5);
			while(true){
				$length = unpack('n',$connection->read(2))[1];
				$answer = $respond($connection->read($length),'tcp');
				is_null($answer) || $connection->write(pack('n',strlen($answer)).$answer);
			}
		});
		return $port;
	}
	throw new Failed('Could not start a mock DNS server');
}

function zone(array $records,array & $log = array(),string $origin = 'example.test') : \Closure {
	$index = array();
	foreach($records as $record){
		$index[$record->name][$record->type] []= $record;
	}
	return static function(Message $query,string $transport) use($index,$origin,& $log) : Message {
		$question = $query->questions[0];
		$log []= $transport.chr(32).$question['name'].chr(32).Record::label($question['type']);
		$soa = Record::create($origin,'SOA',60,array('mname'=>'ns.'.$origin,'rname'=>'admin.'.$origin,'serial'=>1,'refresh'=>60,'retry'=>60,'expire'=>60,'minimum'=>2));
		if(array_key_exists($question['name'],$index) === false){
			$response = $query->reply(Message::NXDOMAIN);
			$response->authority []= $soa;
			return $response;
		}
		$response = $query->reply();
		$name = $question['name'];
		for($hop = 0;$hop < 8;$hop++){
			$sets = $index[$name] ?? array();
			if(isset($sets[$question['type']])){
				array_push($response->answers,...$sets[$question['type']]);
				break;
			} else if(isset($sets[Record::CNAME])){
				$response->answers []= $sets[Record::CNAME][0];
				$name = $sets[Record::CNAME][0]->data;
			} else {
				break;
			}
		}
		if(empty($response->answers)){
			$response->authority []= $soa;
		}
		return $response;
	};
}

function resolverFor(int $port,mixed ...$options) : Resolver {
	return new Resolver(...($options + array('servers'=>array('127.0.0.1:'.$port),'timeout'=>0.5,'attempts'=>2,'search'=>array(),'ndots'=>1,'rotate'=>false,'hosts'=>false)));
}

test('dns : encodes and decodes every record type and rejects malformed messages',function() : void {
	$records = array(
		Record::create('example.test','A',300,'192.0.2.1'),
		Record::create('example.test','AAAA',300,'2001:db8::1'),
		Record::create('www.example.test','CNAME',60,'example.test'),
		Record::create('example.test','NS',60,'ns1.example.test'),
		Record::create('1.2.0.192.in-addr.arpa','PTR',60,'example.test'),
		Record::create('example.test','MX',60,array('preference'=>10,'exchange'=>'mail.example.test')),
		Record::create('example.test','TXT',60,array('v=spf1 -all',str_repeat('x',255))),
		Record::create('example.test','SOA',60,array('mname'=>'ns1.example.test','rname'=>'admin.example.test','serial'=>2026121501,'refresh'=>7200,'retry'=>3600,'expire'=>1209600,'minimum'=>300)),
		Record::create('_sip._tcp.example.test','SRV',60,array('priority'=>1,'weight'=>5,'port'=>5060,'target'=>'sip.example.test')),
		Record::create('example.test','CAA',60,array('flags'=>0,'tag'=>'issue','value'=>'letsencrypt.org')),
		Record::create('example.test','DS',60,array('keyTag'=>12345,'algorithm'=>13,'digestType'=>2,'digest'=>str_repeat('ab',32))),
		Record::create('_443._tcp.example.test','TLSA',60,array('usage'=>3,'selector'=>1,'matching'=>1,'data'=>str_repeat('cd',32))),
		Record::create('example.test','TYPE65280',60,'opaque')
	);
	$message = Message::query('Example.TEST.','MX',true,1232,true);
	$wire = $message->encode();
	$decoded = Message::decode($wire);
	same(array($message->id,false,true,array(array('name'=>'example.test','type'=>15,'class'=>1)),array('size'=>1232,'do'=>true,'version'=>0,'options'=>array())),array($decoded->id,$decoded->response,$decoded->recursionDesired,$decoded->questions,$decoded->edns));
	$reply = $decoded->reply();
	$reply->answers = $records;
	$reply->authoritative = true;
	$parsed = Message::decode($reply->encode());
	same(array(true,true,true,count($records),'NOERROR'),array($parsed->response,$parsed->authoritative,$parsed->recursionAvailable,count($parsed->answers),$parsed->getCodeName()));
	foreach($records as $index => $record){
		$copy = $parsed->answers[$index];
		same(array($record->name,$record->type,$record->ttl,$record->raw),array($copy->name,$copy->type,$copy->ttl,$copy->raw),$record->getTypeName());
		if(is_array($record->data)){
			same($record->data,array_intersect_key($copy->data,$record->data),$record->getTypeName());
		} else {
			same($record->data,$copy->data,$record->getTypeName());
		}
	}
	same('example.test. 60 IN MX 10 mail.example.test',strval($records[5]));
	same(array(1,28,257,65280,'TYPE4660'),array(Record::type('a'),Record::type('AAAA'),Record::type('caa'),Record::type('TYPE65280'),Record::label(0x1234)));
	throws(\InvalidArgumentException::class,fn() : int => Record::type('nope'));
	throws(\InvalidArgumentException::class,fn() : object => Record::create('example.test','A',1,'not an ip'));
	$compressed = pack('n6',7,0x8180,1,2,0,0).chr(7).'example'.chr(4).'test'.chr(0).pack('n2',1,1).chr(0xc0).chr(12).pack('nnNn',5,1,30,6).chr(3).'www'.chr(0xc0).chr(12).chr(3).'www'.chr(0xc0).chr(12).pack('nnNn',1,1,30,4).inet_pton('192.0.2.9');
	$parsed = Message::decode($compressed);
	same(array('example.test','www.example.test','www.example.test','192.0.2.9'),array($parsed->answers[0]->name,$parsed->answers[0]->data,$parsed->answers[1]->name,$parsed->answers[1]->data));
	same(Message::encodeName('www.example.test'),$parsed->answers[0]->raw);
	$header = pack('n6',7,0x8180,1,0,0,0);
	throws(DnsError::class,fn() : object => Message::decode(substr($header,0,10)));
	throws(DnsError::class,fn() : object => Message::decode($header.chr(0xc0).chr(12).pack('n2',1,1)),'backwards');
	throws(DnsError::class,fn() : object => Message::decode($header.chr(5).'ab'),'past the end');
	throws(DnsError::class,fn() : object => Message::decode($header.chr(0x40).'a'.chr(0).pack('n2',1,1)),'Unsupported');
	throws(DnsError::class,fn() : object => Message::decode($header.str_repeat(chr(63).str_repeat('a',63),5).chr(0).pack('n2',1,1)),'longer than 255');
	throws(DnsError::class,fn() : object => Message::decode(pack('n6',7,0x8180,0,1,0,0).chr(0).pack('nnNn',1,1,30,40).'abcd'),'truncated');
	throws(DnsError::class,fn() : object => Message::decode(pack('n6',7,0x8180,0,1,0,0).chr(0).pack('nnNn',1,1,30,3).'abc'),'Malformed A');
	throws(\InvalidArgumentException::class,fn() : string => Message::encodeName('bad..name'));
	throws(\InvalidArgumentException::class,fn() : string => Message::encodeName(str_repeat('a',64).'.test'));
	$big = $decoded->reply();
	foreach(range(1,60) as $number){
		$big->answers []= Record::create('example.test','TXT',60,array(str_repeat('t',200)));
	}
	$truncated = Message::decode($big->encode(512));
	truthy($truncated->truncated and count($truncated->answers) === 0 and strlen($big->encode()) > 12000);
});

test('dns : resolves records over UDP and caches positive and negative answers until the TTL passes',function() : void {
	$log = array();
	$port = nameserver(zone(array(
		Record::create('example.test','A',1,'192.0.2.1'),
		Record::create('example.test','A',1,'192.0.2.2'),
		Record::create('example.test','AAAA',300,'2001:db8::1'),
		Record::create('example.test','MX',300,array('preference'=>20,'exchange'=>'mx2.example.test')),
		Record::create('example.test','MX',300,array('preference'=>10,'exchange'=>'mx1.example.test')),
		Record::create('example.test','TXT',300,array('hello','world')),
		Record::create('example.test','NS',300,'ns1.example.test'),
		Record::create('example.test','CAA',300,array('flags'=>0,'tag'=>'issue','value'=>'ca.test')),
		Record::create('_xmpp._tcp.example.test','SRV',300,array('priority'=>0,'weight'=>1,'port'=>5222,'target'=>'chat.example.test')),
		Record::create('1.2.0.192.in-addr.arpa','PTR',300,'example.test'),
		Record::create('1.0.0.0.0.0.0.0.0.0.0.0.0.0.0.0.0.0.0.0.0.0.0.0.8.b.d.0.1.0.0.2.ip6.arpa','PTR',300,'six.example.test'),
		Record::create('empty.example.test','TXT',300,array('only text'))
	),$log));
	$resolver = resolverFor($port);
	same(array('192.0.2.1','192.0.2.2'),array_map(fn(Record $record) : string => $record->data,$resolver->query('example.test','A')));
	same(array('192.0.2.1','192.0.2.2','2001:db8::1'),$resolver->resolve('example.test'));
	same(array('2001:db8::1'),$resolver->resolve('EXAMPLE.test.',AF_INET6));
	same(array(array('preference'=>20,'exchange'=>'mx2.example.test'),array('preference'=>10,'exchange'=>'mx1.example.test')),array_map(fn(Record $record) : array => $record->data,$resolver->query('example.test','MX')));
	same(array('hello','world'),$resolver->query('example.test','TXT')[0]->data);
	same('ns1.example.test',$resolver->query('example.test',Record::NS)[0]->data);
	same('ca.test',$resolver->query('example.test','CAA')[0]->data['value']);
	same(5222,$resolver->query('_xmpp._tcp.example.test','SRV')[0]->data['port']);
	same(array(array('example.test'),array('six.example.test')),array($resolver->reverse('192.0.2.1'),$resolver->reverse('2001:db8::1')));
	same(array('udp example.test A','udp example.test AAAA','udp example.test MX','udp example.test TXT','udp example.test NS','udp example.test CAA','udp _xmpp._tcp.example.test SRV','udp 1.2.0.192.in-addr.arpa PTR','udp 1.0.0.0.0.0.0.0.0.0.0.0.0.0.0.0.0.0.0.0.0.0.0.0.8.b.d.0.1.0.0.2.ip6.arpa PTR'),$log);
	$log = array();
	$resolver->query('example.test','A');
	$resolver->query('example.test','MX');
	same(array(),$log);
	delay(1.1);
	$resolver->query('example.test','A');
	$resolver->query('example.test','MX');
	same(array('udp example.test A'),$log);
	$log = array();
	same(array(),$resolver->query('missing.example.test','A'));
	same(array(),$resolver->query('missing.example.test','A'));
	same(array(),$resolver->query('empty.example.test','A'));
	same(array(),$resolver->query('empty.example.test','A'));
	same(array('udp missing.example.test A','udp empty.example.test A'),$log);
	delay(2.1);
	$resolver->query('missing.example.test','A');
	same(3,count($log));
	throws(DnsError::class,fn() : array => $resolver->resolve('missing.example.test'),'Could not resolve host : missing.example.test');
	$log = array();
	$resolver->clear();
	$results = all(array_fill(0,20,fn() : array => $resolver->query('example.test','A')));
	same(array(20,1),array(count($results),count($log)));
	$stats = $resolver->getStats();
	truthy($stats['hits'] >= 4 and $stats['queries'] >= 12 and $stats['cached'] >= 1 and $stats['pending'] === 0);
	$bounded = resolverFor($port,cacheSize : 2);
	foreach(array('A','MX','TXT','NS') as $type){
		$bounded->query('example.test',$type);
	}
	same(2,$bounded->getStats()['cached']);
	$capabilities = $resolver->getCapabilities();
	truthy($capabilities['transports']['udp'] and $capabilities['edns'] and $capabilities['dnssec']['denial'] === false and $capabilities['source'] === 'configured');
	same(array('udp://127.0.0.1:'.$port),$resolver->getServers());
});

test('dns : falls back to TCP , retries , fails over and ignores forged responses',function() : void {
	$log = array();
	$records = array(Record::create('example.test','A',60,'192.0.2.1'));
	foreach(range(1,40) as $number){
		$records []= Record::create('big.example.test','TXT',60,array(str_repeat(chr(96 + $number % 26),200)));
	}
	$answer = zone($records,$log);
	$port = nameserver($answer);
	$resolver = resolverFor($port);
	same(40,count($resolver->query('big.example.test','TXT')));
	same(array('udp big.example.test TXT','tcp big.example.test TXT'),$log);
	same(1,$resolver->getStats()['truncated']);
	$tcp = resolverFor($port,servers : array('tcp://127.0.0.1:'.$port));
	$log = array();
	same('192.0.2.1',$tcp->query('example.test')[0]->data);
	same(array('tcp example.test A'),$log);
	$dropped = 0;
	$flaky = nameserver(function(Message $query,string $transport) use($answer,& $dropped) : ? Message {
		return $dropped++ < 1 ? null : $answer($query,$transport);
	});
	$started = microtime(true);
	same('192.0.2.1',resolverFor($flaky,timeout : 0.1)->query('example.test')[0]->data);
	truthy(microtime(true) - $started >= 0.09 and microtime(true) - $started < 1);
	$broken = nameserver(fn(Message $query) : Message => $query->reply(Message::SERVFAIL));
	$silent = nameserver(fn() : null => null);
	$log = array();
	$failover = resolverFor($port,servers : array('127.0.0.1:'.$broken,'127.0.0.1:'.$silent,'127.0.0.1:'.$port),timeout : 0.1);
	same('192.0.2.1',$failover->query('example.test')[0]->data);
	truthy($failover->getStats()['retries'] === 2);
	$error = throws(DnsError::class,fn() : array => resolverFor($broken)->query('example.test'),'SERVFAIL');
	same(Message::SERVFAIL,$error->rcode);
	$started = microtime(true);
	throws(DnsError::class,fn() : array => resolverFor($silent,timeout : 0.05,attempts : 3)->query('example.test'),'did not answer in time');
	$elapsed = microtime(true) - $started;
	truthy($elapsed >= 0.14 and $elapsed < 1,'Three attempts took '.$elapsed.' seconds');
	throws(DnsError::class,fn() : array => resolverFor(1,timeout : 0.2,attempts : 1)->query('example.test'));
	$forged = nameserver(function(Message $query,string $transport) use($answer) : string {
		$fake = $query->reply();
		$fake->id = ($query->id + 1) & 0xffff;
		$fake->answers []= Record::create('example.test','A',60,'203.0.113.66');
		$other = $query->reply();
		$other->questions = array(array('name'=>'evil.test','type'=>1,'class'=>1));
		$other->answers []= Record::create('evil.test','A',60,'203.0.113.67');
		return $transport === 'udp' ? $fake->encode() : $other->encode();
	});
	throws(DnsError::class,fn() : array => resolverFor($forged,timeout : 0.1,attempts : 1)->query('example.test'),'did not answer in time');
	throws(DnsError::class,fn() : array => resolverFor($forged,servers : array('tcp://127.0.0.1:'.$forged),attempts : 1)->query('example.test'),'different question');
	$garbage = nameserver(fn() : string => 'not dns at all');
	throws(DnsError::class,fn() : array => resolverFor($garbage,timeout : 0.1,attempts : 1)->query('example.test'));
	$rotating = resolverFor($port,servers : array('127.0.0.1:'.$broken,'127.0.0.1:'.$port),rotate : true,cacheSize : 0);
	$rotating->query('example.test');
	$rotating->query('example.test');
	same(1,$rotating->getStats()['retries']);
	$alive = TaskState::$alive;
	$task = spawn(fn() : array => resolverFor($silent,timeout : 5)->query('example.test'));
	delay(0.02);
	$task->cancel();
	$started = microtime(true);
	throws(\Throwable::class,fn() : mixed => $task->await());
	truthy(microtime(true) - $started < 0.5);
	same($alive,TaskState::$alive);
	throws(\InvalidArgumentException::class,fn() : object => new Resolver(array('ftp://127.0.0.1')));
	throws(\InvalidArgumentException::class,fn() : object => new Resolver(array('127.0.0.1'),0));
});

test('dns : applies hosts , search domains , CNAME chains and address families',function() : void {
	$log = array();
	$port = nameserver(zone(array(
		Record::create('db.corp.test','A',60,'10.0.0.5'),
		Record::create('api.example.test','A',60,'192.0.2.10'),
		Record::create('www.example.test','CNAME',60,'edge.example.test'),
		Record::create('edge.example.test','CNAME',60,'origin.example.test'),
		Record::create('origin.example.test','A',60,'192.0.2.20'),
		Record::create('origin.example.test','AAAA',60,'2001:db8::20'),
		Record::create('loop.example.test','CNAME',60,'loop.example.test'),
		Record::create('six.example.test','AAAA',60,'2001:db8::6'),
		Record::create('xn--bcher-kva.example.test','A',60,'192.0.2.30')
	),$log));
	$resolver = resolverFor($port,search : array('corp.test','example.test.'),ndots : 2,hosts : array('Pinned.Test'=>array('::1','127.0.0.9'),'only6.test'=>'::2'));
	same(array('127.0.0.9','::1'),$resolver->resolve('pinned.test'));
	same(array('::1'),$resolver->resolve('PINNED.test',AF_INET6));
	same(array('::2'),$resolver->resolve('only6.test'));
	same(array(),$log);
	same(array('192.0.2.1'),$resolver->resolve('192.0.2.1'));
	same(array('::1'),$resolver->resolve('[::1]'));
	same(array('10.0.0.5'),$resolver->resolve('db'));
	same(array('192.0.2.10'),$resolver->resolve('api'));
	truthy(in_array('udp api.corp.test A',$log,true) and in_array('udp api.example.test A',$log,true) and in_array('udp api A',$log,true) === false);
	$log = array();
	same(array('192.0.2.10'),$resolver->resolve('api.example.test'));
	same(array(),$log);
	$resolver->clear();
	same(array('192.0.2.10'),$resolver->resolve('api.example.test'));
	sort($log);
	same(array('udp api.example.test A','udp api.example.test AAAA'),array_values(array_unique($log)));
	$log = array();
	same(array('192.0.2.20','2001:db8::20'),$resolver->resolve('www.example.test.'));
	same(2,count($log));
	same(array('192.0.2.20'),array_map(fn(Record $record) : string => $record->data,$resolver->query('www.example.test','A')));
	same('edge.example.test',$resolver->query('www.example.test','CNAME')[0]->data);
	same(array('2001:db8::6'),$resolver->resolve('six.example.test'));
	throws(DnsError::class,fn() : array => $resolver->query('loop.example.test','A'),'is too long');
	same(array('2001:db8::20','192.0.2.20'),resolverFor($port,preferIpv6 : true)->resolve('origin.example.test'));
	if(function_exists('idn_to_ascii')){
		same(array('192.0.2.30'),$resolver->resolve('bücher.example.test'));
	}
	same(array('corp.test','example.test'),$resolver->getSearch());
	$file = tempnam(sys_get_temp_dir(),'hosts');
	file_put_contents($file,"# comment\n127.0.0.1 localhost me.test # trailing\n::1 localhost\n192.0.2.7\tfile.test FILE2.test\nnot-an-ip broken.test\n");
	same(array('localhost'=>array('127.0.0.1','::1'),'me.test'=>array('127.0.0.1'),'file.test'=>array('192.0.2.7'),'file2.test'=>array('192.0.2.7')),Resolver::hostsFile($file));
	file_put_contents($file,"# generated\nnameserver 192.0.2.53\nnameserver 2001:db8::53 ; second\nnameserver fe80::1%eth0\nsearch a.test b.test\noptions ndots:3 rotate timeout:1\n");
	same(array('servers'=>array('192.0.2.53','2001:db8::53'),'search'=>array('a.test','b.test'),'ndots'=>3,'rotate'=>true),Resolver::system($file));
	unlink($file);
	$base = 'HKEY_LOCAL_MACHINE\\SYSTEM\\CurrentControlSet\\Services\\Tcpip\\Parameters';
	$value = static fn(string $name,string $data,string $type = 'REG_SZ') : string => '    '.$name.'    '.$type.'    '.$data."\r\n";
	$dump = "\r\n".$base."\r\n".$value('DataBasePath','%SystemRoot%\\System32\\drivers\\etc','REG_EXPAND_SZ').$value('Domain',strval(null)).$value('NameServer',strval(null)).$value('DhcpNameServer','192.0.2.1 192.0.2.2').$value('DhcpDomain','lan.test').$value('Hostname','DESKTOP');
	$dump .= "\r\n".$base.'\\Interfaces'."\r\n\r\n".$base.'\\Interfaces\\{11111111-aaaa}'."\r\n".$value('EnableDHCP','0x1','REG_DWORD').$value('DhcpNameServer','198.51.100.9').$value('LeaseTerminatesTime','0x'.dechex(1000),'REG_DWORD').$value('NameServer',strval(null));
	$dump .= "\r\n".$base.'\\Interfaces\\{22222222-bbbb}'."\r\n".$value('NameServer','203.0.113.5,203.0.113.6').$value('DhcpNameServer','192.0.2.1').$value('LeaseTerminatesTime','0x'.dechex(5000),'REG_DWORD');
	$dump .= "\r\n".$base.'\\Interfaces\\{22222222-bbbb}\\4d79576966'."\r\n".$value('DhcpNameServer','198.51.100.77');
	$dump .= "\r\n".$base.'\\Winsock'."\r\n".$value('NameServer','198.51.100.88')."End of search: 12 match(es) found.\r\n";
	same(array('servers'=>array('192.0.2.1','192.0.2.2','203.0.113.5','203.0.113.6'),'search'=>array('lan.test'),'ndots'=>1,'rotate'=>false),Resolver::registry($dump,2000));
	$dump = "\r\n".$base."\r\n".$value('SearchList','corp.test,office.test').$value('NameServer',strval(null))."\r\n".$base.'\\Interfaces\\{11111111-aaaa}'."\r\n".$value('DhcpNameServer','198.51.100.9 not-an-ip').$value('LeaseTerminatesTime','0x'.dechex(1000),'REG_DWORD')."\r\n".$base.'\\Interfaces\\{33333333-cccc}'."\r\n".$value('DhcpNameServer','198.51.100.10\\0198.51.100.11','REG_MULTI_SZ').$value('LeaseTerminatesTime','0x'.dechex(5000),'REG_DWORD');
	same(array('servers'=>array('198.51.100.10','198.51.100.11'),'search'=>array('corp.test','office.test'),'ndots'=>1,'rotate'=>false),Resolver::registry($dump,2000));
	same(array('198.51.100.9','198.51.100.10','198.51.100.11'),Resolver::registry($dump,9000)['servers']);
	same(array('servers'=>array(),'search'=>array(),'ndots'=>1,'rotate'=>false),Resolver::registry('ERROR: The system was unable to find the specified registry key or value.'));
	throws(DnsError::class,fn() : array => $resolver->resolve(''),'empty');
	same(array('127.0.0.1'),resolve('127.0.0.1'));
	truthy(in_array('127.0.0.1',resolve('localhost'),true) or in_array('::1',resolve('localhost'),true));
});

test('dns : queries over TLS and verifies the certificate of the server',function() : void {
	$files = certificates();
	$log = array();
	$port = nameserver(zone(array(Record::create('example.test','A',60,'192.0.2.1')),$log),new TlsContext(certificateFile : $files['cert'],privateKeyFile : $files['key']));
	$resolver = resolverFor($port,servers : array('tls://127.0.0.1:'.$port.'#localhost'),tls : new TlsContext(caFile : $files['ca']));
	same('192.0.2.1',$resolver->query('example.test')[0]->data);
	same(array('tcp example.test A'),$log);
	$named = resolverFor($port,servers : array('tls://localhost:'.$port),tls : new TlsContext(caFile : $files['ca']),bootstrap : array('localhost'=>'127.0.0.1'));
	same('192.0.2.1',$named->query('example.test')[0]->data);
	throws(DnsError::class,fn() : array => resolverFor($port,servers : array('tls://127.0.0.1:'.$port.'#wrong.test'),tls : new TlsContext(caFile : $files['ca']),attempts : 1)->query('example.test'),'TLS handshake failed');
	throws(DnsError::class,fn() : array => resolverFor($port,servers : array('tls://127.0.0.1:'.$port.'#localhost'),attempts : 1)->query('example.test'),'TLS handshake failed');
});

test('dns : queries over HTTPS through the HTTP client on HTTP/2 and HTTP/1.1',function() : void {
	$files = certificates();
	$log = array();
	$zone = zone(array(Record::create('example.test','A',60,'192.0.2.1'),Record::create('example.test','TXT',60,str_repeat('long text ',120)),Record::create('v6.example.test','AAAA',60,'2001:db8::1')),$log);
	$seen = array();
	$handler = function(Request $request) use($zone,& $seen) : Response {
		$seen []= $request->getMethod().chr(32).$request->getUri()->path.chr(32).$request->getVersion().chr(32).$request->getHeader('content-type');
		if($request->getUri()->path !== '/dns-query'){
			return Response::text('Not Found',404);
		}
		return new Response(200,array('content-type'=>'application/dns-message'),$zone(Message::decode($request->text()),'https')->encode());
	};
	foreach(array(true,false) as $http2){
		$server = (new HttpServer($handler,http2 : $http2))->listen('127.0.0.1',0,new TlsContext(certificateFile : $files['cert'],privateKeyFile : $files['key']));
		Suite::$servers []= $server;
		$seen = $log = array();
		$resolver = resolverFor(0,servers : array('https://localhost:'.$server->getPort().'/dns-query'),tls : new TlsContext(caFile : $files['ca']),bootstrap : array('localhost'=>'127.0.0.1'));
		same('192.0.2.1',$resolver->query('example.test')[0]->data);
		same(array('POST /dns-query '.($http2 ? '2' : '1.1').' application/dns-message'),$seen);
		same(1200,strlen(implode((array) $resolver->query('example.test','TXT')[0]->data)));
		same(array('192.0.2.1'),$resolver->resolve('example.test'));
		same(array('2001:db8::1'),$resolver->resolve('v6.example.test'));
		same(array(),$resolver->query('missing.example.test'));
		same($http2 ? 1 : 2,$server->getStats()['connections'],'Queries share connections '.($http2 ? 'h2' : 'h1'));
		truthy(in_array('https example.test TXT',$log,true) and in_array('https v6.example.test AAAA',$log,true));
		$direct = resolverFor(0,servers : array('https://127.0.0.1:'.$server->getPort().'/dns-query'),tls : new TlsContext(caFile : $files['ca']));
		same('192.0.2.1',$direct->query('example.test')[0]->data);
		throws(DnsError::class,fn() : array => resolverFor(0,servers : array('https://127.0.0.1:'.$server->getPort().'/other'),tls : new TlsContext(caFile : $files['ca']),attempts : 1)->query('example.test'),'status 404');
		throws(DnsError::class,fn() : array => resolverFor(0,servers : array('https://127.0.0.1:'.$server->getPort().'/dns-query'),attempts : 1)->query('example.test'));
	}
});

function signer(string $zone,int $algorithm,int $flags = 257) : array {
	if($algorithm === 15){
		$pair = sodium_crypto_sign_keypair();
		$public = sodium_crypto_sign_publickey($pair);
		$sign = static fn(string $data) : string => sodium_crypto_sign_detached($data,sodium_crypto_sign_secretkey($pair));
	} else if($algorithm === 13){
		$key = openssl_pkey_new(array('private_key_type'=>OPENSSL_KEYTYPE_EC,'curve_name'=>'prime256v1','config'=>certificates()['config']));
		$details = openssl_pkey_get_details($key)['ec'];
		$public = str_pad($details['x'],32,chr(0),STR_PAD_LEFT).str_pad($details['y'],32,chr(0),STR_PAD_LEFT);
		$sign = static function(string $data) use($key) : string {
			openssl_sign($data,$der,$key,OPENSSL_ALGO_SHA256);
			$offset = 2 + (ord($der[1]) & 0x80 ? ord($der[1]) & 0x7f : 0);
			$parts = array();
			for($i = 0;$i < 2;$i++){
				$size = ord($der[$offset + 1]);
				$parts []= str_pad(ltrim(substr($der,$offset + 2,$size),chr(0)),32,chr(0),STR_PAD_LEFT);
				$offset += 2 + $size;
			}
			return implode($parts);
		};
	} else {
		$key = openssl_pkey_new(array('private_key_type'=>OPENSSL_KEYTYPE_RSA,'private_key_bits'=>2048,'config'=>certificates()['config']));
		$details = openssl_pkey_get_details($key)['rsa'];
		$public = chr(strlen($details['e'])).$details['e'].$details['n'];
		$sign = static function(string $data) use($key,$algorithm) : string {
			openssl_sign($data,$signature,$key,$algorithm === 10 ? OPENSSL_ALGO_SHA512 : OPENSSL_ALGO_SHA256);
			return $signature;
		};
	}
	$record = Record::create($zone,'DNSKEY',3600,array('flags'=>$flags,'protocol'=>3,'algorithm'=>$algorithm,'key'=>$public));
	$record = Message::decode((function() use($record) : string {
		$message = new Message;
		$message->answers []= $record;
		return $message->encode();
	})())->answers[0];
	return array('zone'=>$zone,'algorithm'=>$algorithm,'record'=>$record,'sign'=>$sign,'ds'=>Record::create($zone,'DS',3600,array('keyTag'=>$record->data['keyTag'],'algorithm'=>$algorithm,'digestType'=>2,'digest'=>Dnssec::digest($zone,$record->raw,2))));
}

function signature(array $signer,array $records,int $inception = -3600,int $expiration = 3600) : Record {
	$owner = current($records)->name;
	$fields = array('typeCovered'=>current($records)->type,'algorithm'=>$signer['algorithm'],'labels'=>$owner === strval(null) ? 0 : count(explode(chr(46),$owner)),'originalTtl'=>current($records)->ttl,'expiration'=>time() + $expiration,'inception'=>time() + $inception,'keyTag'=>$signer['record']->data['keyTag'],'signer'=>$signer['zone'],'signature'=>strval(null));
	$unsigned = new Record($owner,Record::RRSIG,current($records)->ttl,$fields,Record::pack(Record::RRSIG,$fields));
	$fields['signature'] = $signer['sign'](Dnssec::signedData($records,$unsigned));
	return new Record($owner,Record::RRSIG,current($records)->ttl,$fields,Record::pack(Record::RRSIG,$fields));
}

test('dns : validates DNSSEC chains of trust and detects forged or expired signatures',function() : void {
	extension_loaded('openssl') || skip('The openssl extension is not loaded');
	$root = signer(strval(null),8);
	$tld = signer('test',13);
	$leaf = signer('example.test',function_exists('sodium_crypto_sign_keypair') ? 15 : 10);
	same(array(8=>'RSASHA256',13=>'ECDSAP256SHA256'),array_intersect_key(Dnssec::supported(),array(8=>1,13=>1)));
	$sets = array(
		array($root,array($root['record'])),
		array($root,array($tld['ds'])),
		array($tld,array($tld['record'])),
		array($tld,array($leaf['ds'])),
		array($leaf,array($leaf['record'])),
		array($leaf,array(Record::create('www.example.test','A',300,'192.0.2.80'),Record::create('www.example.test','A',300,'192.0.2.81'))),
		array($leaf,array(Record::create('alias.example.test','CNAME',300,'www.example.test'))),
		array($leaf,array(Record::create('example.test','MX',300,array('preference'=>5,'exchange'=>'Mail.Example.Test'))))
	);
	$build = static function(array $sets,array $overrides = array()) : array {
		$records = array();
		foreach($sets as $index => list($signer,$set)){
			$signature = signature($signer,$set,...($overrides['times'][$index] ?? array()));
			array_push($records,...($overrides['records'][$index] ?? $set));
			$records []= $signature;
		}
		return $records;
	};
	$serve = static function(array $records) : int {
		$index = array();
		foreach($records as $record){
			$index[$record->name][$record->type === Record::RRSIG ? $record->data['typeCovered'] : $record->type] []= $record;
		}
		return nameserver(static function(Message $query) use($index) : Message {
			$question = $query->questions[0];
			$response = $query->reply();
			$name = $question['name'];
			for($hop = 0;$hop < 4;$hop++){
				$sets = $index[$name] ?? array();
				if(isset($sets[$question['type']])){
					array_push($response->answers,...$sets[$question['type']]);
					break;
				} else if(isset($sets[Record::CNAME])){
					array_push($response->answers,...$sets[Record::CNAME]);
					$name = array_values(array_filter($sets[Record::CNAME],fn(Record $record) : bool => $record->type === Record::CNAME))[0]->data;
				} else {
					break;
				}
			}
			if($query->edns['do'] ?? false){
				return $response;
			}
			$response->answers = array_values(array_filter($response->answers,fn(Record $record) : bool => $record->type !== Record::RRSIG));
			return $response;
		});
	};
	$anchors = array($root['ds']->data);
	$port = $serve($build($sets));
	$resolver = resolverFor($port,anchors : $anchors);
	same(array('192.0.2.80','192.0.2.81'),array_map(fn(Record $record) : string => $record->data,$resolver->secure('www.example.test','A')));
	same(array('192.0.2.80','192.0.2.81'),array_map(fn(Record $record) : string => $record->data,$resolver->secure('alias.example.test','A')));
	same('mail.example.test',$resolver->secure('example.test','MX')[0]->data['exchange']);
	same(1,count($resolver->secure('example.test','DNSKEY')));
	same(2,count($resolver->query('www.example.test','A')));
	throws(DnsError::class,fn() : array => $resolver->secure('www.example.test','AAAA'),'authenticated denial is not supported');
	throws(DnsError::class,fn() : array => resolverFor($port,anchors : array($tld['ds']->data))->secure('www.example.test'),'not signed by a trusted key');
	throws(DnsError::class,fn() : array => resolverFor($port)->secure('www.example.test'),'not signed by a trusted key');
	$forged = $serve($build($sets,array('records'=>array(5=>array(Record::create('www.example.test','A',300,'203.0.113.66'))))));
	throws(DnsError::class,fn() : array => resolverFor($forged,anchors : $anchors)->secure('www.example.test'),'could not be verified');
	$expired = $serve($build($sets,array('times'=>array(5=>array(-7200,-3600)))));
	throws(DnsError::class,fn() : array => resolverFor($expired,anchors : $anchors)->secure('www.example.test'),'could not be verified');
	$hijacked = signer('example.test',13);
	$swapped = $sets;
	$swapped[4] = array($hijacked,array($hijacked['record']));
	$swapped[5][0] = $hijacked;
	throws(DnsError::class,fn() : array => resolverFor($serve($build($swapped)),anchors : $anchors)->secure('www.example.test'),'not signed by a trusted key');
	$unsigned = $serve(array(Record::create('www.example.test','A',300,'192.0.2.80')));
	throws(DnsError::class,fn() : array => resolverFor($unsigned,anchors : $anchors)->secure('www.example.test'),'could not be verified');
	same(Dnssec::keyTag($root['record']->raw),$root['record']->data['keyTag']);
	truthy(Dnssec::matches($root['record'],$root['ds']->data) and Dnssec::matches($tld['record'],$root['ds']->data) === false);
});

?>