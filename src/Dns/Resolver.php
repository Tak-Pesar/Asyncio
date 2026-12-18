<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Dns;

use Tak\Asyncio\Cancellation;

use Tak\Asyncio\Promise\DeferredFuture;

use Tak\Asyncio\Socket\StreamSocket;

use Tak\Asyncio\Socket\TlsContext;

use Tak\Asyncio\Errors\TimeoutError;

use function Tak\Asyncio\settle;

use function Tak\Asyncio\cancellation;

final class Resolver {
	public const array FALLBACK = array('1.1.1.1','8.8.8.8');

	private array $servers = array();
	private array $search = array();
	private array $hosts = array();
	private array $cache = array();
	private array $pending = array();
	private array $trusted = array();
	private array $stats = array('queries'=>0,'hits'=>0,'misses'=>0,'retries'=>0,'failures'=>0,'truncated'=>0);
	private int $ndots = 1;
	private bool $rotate = false;
	private int $cursor = 0;
	private string $source = 'configured';
	private ? object $http = null;
	private ? self $bootstrapper = null;

	public function __construct(? array $servers = null,private readonly float $timeout = 3,private readonly int $attempts = 2,? array $search = null,? int $ndots = null,? bool $rotate = null,private readonly bool $dnssec = false,private readonly int $udpSize = 1232,array | bool $hosts = true,private readonly int $cacheSize = 4096,private readonly int $maxTtl = 86400,private readonly int $negativeTtl = 300,private readonly bool $preferIpv6 = false,private readonly array $anchors = Dnssec::ANCHORS,private readonly array $bootstrap = array(),private readonly ? TlsContext $tls = null){
		$system = (is_null($servers) or is_null($search) or is_null($ndots) or is_null($rotate)) ? self::system() : array();
		if(is_null($servers)){
			$servers = $system['servers'];
			$this->source = 'system';
			if(empty($servers)){
				$servers = self::FALLBACK;
				$this->source = 'fallback';
			}
		}
		foreach($servers as $server){
			$this->servers []= self::server($server);
		}
		$this->search = array_values(array_map(static fn(string $domain) : string => strtolower(trim($domain,chr(46))),$search ?? $system['search']));
		$this->ndots = $ndots ?? $system['ndots'];
		$this->rotate = $rotate ?? $system['rotate'];
		if($attempts < 1 or $timeout <= 0){
			throw new \InvalidArgumentException('The attempts and the timeout of a resolver must be positive');
		}
		$this->hosts = is_array($hosts) ? self::normalizeHosts($hosts) : ($hosts ? self::hostsFile() : array());
	}
	public static function system(? string $path = null) : array {
		$config = array('servers'=>array(),'search'=>array(),'ndots'=>1,'rotate'=>false);
		if(is_null($path) and PHP_OS_FAMILY === 'Windows'){
			return self::registry();
		}
		$path ??= is_readable('/etc/resolv.conf') ? '/etc/resolv.conf' : strval(getenv('PREFIX')).'/etc/resolv.conf';
		$lines = is_readable($path) ? file($path,FILE_IGNORE_NEW_LINES | FILE_SKIP_EMPTY_LINES) : array();
		foreach($lines as $line){
			$parts = preg_split('/\s+/',trim(strval(preg_replace('/[#;].*$/',strval(null),$line))),-1,PREG_SPLIT_NO_EMPTY);
			$keyword = strtolower(strval(array_shift($parts)));
			if($keyword === 'nameserver' and isset($parts[0]) and filter_var($parts[0],FILTER_VALIDATE_IP)){
				$config['servers'] []= $parts[0];
			} else if($keyword === 'search' or $keyword === 'domain'){
				$config['search'] = $parts;
			} else if($keyword === 'options'){
				foreach($parts as $option){
					if(preg_match('/^ndots:(\d+)$/',$option,$match)){
						$config['ndots'] = min(15,intval($match[1]));
					} else if($option === 'rotate'){
						$config['rotate'] = true;
					}
				}
			}
		}
		$local = getenv('LOCALDOMAIN');
		if(is_string($local) and $local !== strval(null)){
			$config['search'] = preg_split('/\s+/',trim($local),-1,PREG_SPLIT_NO_EMPTY);
		}
		return $config;
	}
	public static function registry(? string $dump = null,? int $now = null) : array {
		static $cached = array(0.0,null);
		$config = array('servers'=>array(),'search'=>array(),'ndots'=>1,'rotate'=>false);
		$fresh = is_null($dump);
		if($fresh and $cached[false] > microtime(true)){
			return $cached[true];
		}
		$dump ??= function_exists('shell_exec') ? strval(@shell_exec('reg query "HKLM\\SYSTEM\\CurrentControlSet\\Services\\Tcpip\\Parameters" /s 2>NUL')) : strval(null);
		$keys = array();
		$key = null;
		foreach(preg_split('/\R/',$dump) as $line){
			if(preg_match('/^HKEY_LOCAL_MACHINE\\\\.*\\\\Tcpip\\\\Parameters(\\\\.*)?$/i',trim($line),$match) === 1){
				$key = strtolower(strval($match[1] ?? null));
			} else if(is_null($key) === false and preg_match('/^\s+(\w+)\s+REG_\w+(?:\s+(.*))?$/',$line,$match) === 1){
				$keys[$key][strtolower($match[1])] = trim(strval($match[2] ?? null));
			}
		}
		$split = static fn(? string $value) : array => preg_split('/(?:[\s,]|\\\\0)+/',strval($value),-1,PREG_SPLIT_NO_EMPTY);
		$ranked = array(array(),array(),array(),array());
		foreach($keys as $key => $values){
			$adapter = preg_match('/^\\\\interfaces\\\\[^\\\\]+$/',$key) === 1;
			if($key === strval(null) or $adapter){
				$leased = intval(strval($values['leaseterminatestime'] ?? 0),16) > ($now ?? time());
				array_push($ranked[$adapter ? 1 : 0],...$split($values['nameserver'] ?? null));
				array_push($ranked[$adapter ? ($leased ? 2 : 3) : 0],...$split($values['dhcpnameserver'] ?? null));
			}
		}
		$servers = array_filter(array_merge($ranked[0],$ranked[1],$ranked[2]) ?: $ranked[3],static fn(string $server) : bool => filter_var($server,FILTER_VALIDATE_IP) !== false);
		$config['servers'] = array_slice(array_values(array_unique($servers)),0,4);
		$global = $keys[strval(null)] ?? array();
		$config['search'] = $split(($global['searchlist'] ?? null) ?: ($global['domain'] ?? null) ?: ($global['dhcpdomain'] ?? null));
		if($fresh){
			$cached = array(microtime(true) + 60,$config);
		}
		return $config;
	}
	public static function hostsFile(? string $path = null) : array {
		$path ??= PHP_OS_FAMILY === 'Windows' ? getenv('SystemRoot').'\\System32\\drivers\\etc\\hosts' : '/etc/hosts';
		$hosts = array();
		$lines = is_readable($path) ? file($path,FILE_IGNORE_NEW_LINES | FILE_SKIP_EMPTY_LINES) : array();
		foreach($lines as $line){
			$parts = preg_split('/\s+/',trim(strval(strstr($line.chr(35),chr(35),true))),-1,PREG_SPLIT_NO_EMPTY);
			$address = array_shift($parts);
			if(is_null($address) === false and filter_var($address,FILTER_VALIDATE_IP)){
				foreach($parts as $name){
					$hosts[strtolower($name)] []= $address;
				}
			}
		}
		$hosts['localhost'] ??= array('127.0.0.1');
		return self::normalizeHosts($hosts);
	}
	private static function normalizeHosts(array $hosts) : array {
		$normalized = array();
		foreach($hosts as $name => $addresses){
			$addresses = array_values(array_unique(array_filter((array) $addresses,static fn(mixed $address) : bool => is_string($address) and filter_var($address,FILTER_VALIDATE_IP) !== false)));
			usort($addresses,static fn(string $a,string $b) : int => str_contains($a,chr(58)) <=> str_contains($b,chr(58)));
			if($addresses){
				$normalized[strtolower(rtrim(strval($name),chr(46)))] = $addresses;
			}
		}
		return $normalized;
	}
	private static function server(string $spec) : array {
		if(str_contains($spec,'://') === false){
			$spec = 'udp://'.(filter_var($spec,FILTER_VALIDATE_IP,FILTER_FLAG_IPV6) ? chr(91).$spec.chr(93) : $spec);
		}
		$parts = parse_url($spec);
		$scheme = strtolower(strval($parts['scheme'] ?? null));
		if($parts === false or isset($parts['host']) === false or in_array($scheme,array('udp','tcp','tls','https'),true) === false){
			throw new \InvalidArgumentException('Invalid DNS server '.$spec.' !');
		}
		$host = trim($parts['host'],'[]');
		$literal = filter_var($host,FILTER_VALIDATE_IP) !== false;
		return array(
			'scheme'=>$scheme,
			'host'=>$host,
			'port'=>intval($parts['port'] ?? match($scheme){
				'tls' => 853,
				'https' => 443,
				default => 53
			}),
			'name'=>$parts['fragment'] ?? ($literal ? null : $host),
			'url'=>$scheme === 'https' ? strval(strstr($spec.chr(35),chr(35),true)) : null
		);
	}
	public static function normalize(string $name) : string {
		$name = strtolower(rtrim(trim($name),chr(46)));
		if(preg_match('/[^\x00-\x7f]/',$name) and function_exists('idn_to_ascii')){
			$ascii = idn_to_ascii($name,IDNA_DEFAULT,INTL_IDNA_VARIANT_UTS46);
			$name = is_string($ascii) ? strtolower($ascii) : $name;
		}
		return $name;
	}
	public function resolve(string $host,? int $family = null,? Cancellation $cancellation = null) : array {
		$host = trim($host,'[]');
		if(filter_var($host,FILTER_VALIDATE_IP)){
			return array($host);
		}
		$host = self::normalize($host);
		if($host === strval(null)){
			throw new DnsError('Could not resolve host : the name is empty');
		}
		$wanted = static fn(string $address) : bool => is_null($family) or (str_contains($address,chr(58)) ? AF_INET6 : AF_INET) === $family;
		if(array_key_exists($host,$this->hosts)){
			$addresses = array_values(array_filter($this->hosts[$host],$wanted));
			if($addresses){
				return $addresses;
			}
		}
		$types = array_filter(array(Record::A=>$family !== AF_INET6,Record::AAAA=>$family !== AF_INET));
		$last = null;
		foreach($this->candidates($host) as $candidate){
			$queries = array();
			foreach(array_keys($types) as $type){
				$queries[$type] = fn() : array => $this->query($candidate,$type,$cancellation);
			}
			list($errors,$results) = count($queries) === 1 ? $this->single($queries) : settle($queries,$cancellation);
			if($cancellation?->isRequested() or cancellation()?->isRequested()){
				throw current($errors) ?: new DnsError('Could not resolve host : '.$host.' , the lookup was cancelled');
			}
			$found = array(Record::A=>array(),Record::AAAA=>array());
			foreach($results as $type => $records){
				foreach($records as $record){
					$found[$type] []= $record->data;
				}
			}
			$addresses = $this->preferIpv6 ? array_merge($found[Record::AAAA],$found[Record::A]) : array_merge($found[Record::A],$found[Record::AAAA]);
			if($addresses){
				return array_values(array_unique($addresses));
			}
			$last = current($errors) ?: $last;
		}
		throw new DnsError('Could not resolve host : '.$host.(is_null($last) ? strval(null) : ' , '.$last->getMessage()),$last instanceof DnsError ? $last->rcode : 0,$last);
	}
	private function single(array $queries) : array {
		try {
			return array(array(),array(key($queries)=>call_user_func(current($queries))));
		} catch(\Throwable $error){
			return array(array(key($queries)=>$error),array());
		}
	}
	private function candidates(string $host) : array {
		$absolute = str_ends_with($host,chr(46));
		$host = rtrim($host,chr(46));
		if($absolute or empty($this->search)){
			return array($host);
		}
		$searched = array_map(static fn(string $domain) : string => $host.chr(46).$domain,$this->search);
		return substr_count($host,chr(46)) >= $this->ndots ? array_merge(array($host),$searched) : array_merge($searched,array($host));
	}
	public function reverse(string $address,? Cancellation $cancellation = null) : array {
		$binary = @inet_pton($address);
		if($binary === false){
			throw new \InvalidArgumentException('Invalid IP !');
		} else if(strlen($binary) === 4){
			$name = implode(chr(46),array_reverse(explode(chr(46),inet_ntop($binary)))).'.in-addr.arpa';
		} else {
			$name = implode(chr(46),str_split(strrev(bin2hex($binary)))).'.ip6.arpa';
		}
		return array_map(static fn(Record $record) : string => $record->data,$this->query($name,Record::PTR,$cancellation));
	}
	public function query(string $name,int | string $type = Record::A,? Cancellation $cancellation = null) : array {
		$type = Record::type($type);
		$name = self::normalize($name);
		$key = $name.chr(0).$type;
		if(array_key_exists($key,$this->cache)){
			if($this->cache[$key][0] > microtime(true)){
				$this->stats['hits']++;
				return $this->cache[$key][1];
			}
			unset($this->cache[$key]);
		}
		$this->stats['misses']++;
		if(is_null($cancellation) and array_key_exists($key,$this->pending)){
			return $this->pending[$key]->getFuture()->await();
		}
		$deferred = new DeferredFuture;
		$deferred->getFuture()->ignore();
		if(is_null($cancellation)){
			$this->pending[$key] = $deferred;
		}
		try {
			$records = $this->answer($name,$type,$cancellation,$ttl);
			$this->store($key,$records,$ttl);
			$deferred->complete($records);
			return $records;
		} catch(\Throwable $error){
			$deferred->error($error);
			throw $error;
		} finally {
			if(($this->pending[$key] ?? null) === $deferred){
				unset($this->pending[$key]);
			}
		}
	}
	private function answer(string $name,int $type,? Cancellation $cancellation,? int & $ttl) : array {
		$target = $name;
		$ttl = $this->maxTtl;
		for($hop = 0;$hop < 8;$hop++){
			$response = $this->lookup($target,$type,$cancellation);
			$records = array();
			$aliases = array($target=>true);
			$next = null;
			foreach($response->answers as $record){
				if($record->type === Record::CNAME and $type !== Record::CNAME and $type !== Record::ANY and array_key_exists($record->name,$aliases)){
					$aliases[$record->data] = true;
					$next = $record->data;
					$ttl = min($ttl,$record->ttl);
				}
			}
			foreach($response->answers as $record){
				if(($record->type === $type or $type === Record::ANY) and array_key_exists($record->name,$aliases)){
					$records []= $record;
					$ttl = min($ttl,$record->ttl);
				}
			}
			if($records or is_null($next) or $response->rcode !== Message::NOERROR){
				if(empty($records)){
					$ttl = min($this->negativeTtl,5);
					foreach($response->authority as $record){
						if($record->type === Record::SOA){
							$ttl = min($this->negativeTtl,$record->ttl,$record->data['minimum']);
						}
					}
				}
				return $records;
			}
			$target = $next;
		}
		throw new DnsError('The CNAME chain of '.$name.' is too long');
	}
	private function store(string $key,array $records,int $ttl) : void {
		$ttl = min($ttl,$this->maxTtl);
		if($ttl > 0 and $this->cacheSize > 0){
			if(count($this->cache) >= $this->cacheSize){
				$now = microtime(true);
				$this->cache = array_filter($this->cache,static fn(array $entry) : bool => $entry[0] > $now);
				while(count($this->cache) >= $this->cacheSize){
					unset($this->cache[array_key_first($this->cache)]);
				}
			}
			$this->cache[$key] = array(microtime(true) + $ttl,$records);
		}
	}
	public function lookup(string $name,int | string $type = Record::A,? Cancellation $cancellation = null,? bool $dnssec = null,bool $checkingDisabled = false) : Message {
		$type = Record::type($type);
		$name = self::normalize($name);
		$this->stats['queries']++;
		$servers = $this->servers;
		if($this->rotate and count($servers) > 1){
			$shift = $this->cursor++ % count($servers);
			$servers = array_merge(array_slice($servers,$shift),array_slice($servers,0,$shift));
		}
		$last = null;
		for($attempt = 0;$attempt < $this->attempts;$attempt++){
			foreach($servers as $server){
				$query = Message::query($name,$type,true,$this->udpSize,$dnssec ?? $this->dnssec,$checkingDisabled);
				try {
					$response = $this->exchange($server,$query,$cancellation);
				} catch(\Throwable $error){
					if($cancellation?->isRequested() or cancellation()?->isRequested()){
						throw $error;
					}
					$last = $error;
					$this->stats['retries']++;
					continue;
				}
				if(in_array($response->rcode,array(Message::SERVFAIL,Message::NOTIMP,Message::REFUSED,Message::FORMERR),true)){
					$last = new DnsError('The DNS server '.$server['host'].' answered '.$response->getCodeName(),$response->rcode);
					$this->stats['retries']++;
					continue;
				}
				return $response;
			}
		}
		$this->stats['failures']++;
		throw new DnsError('Could not query '.$name.' , '.(is_null($last) ? 'no DNS server is configured' : $last->getMessage()),$last instanceof DnsError ? $last->rcode : 0,$last);
	}
	private function exchange(array $server,Message $query,? Cancellation $cancellation) : Message {
		if($server['scheme'] === 'https'){
			$query->id = 0;
		}
		$wire = $query->encode();
		$data = match($server['scheme']){
			'udp' => $this->datagram($server,$wire,$query->id,$cancellation),
			'tcp' => $this->stream($server,$wire,false,$cancellation),
			'tls' => $this->stream($server,$wire,true,$cancellation),
			'https' => $this->https($server,$wire,$cancellation)
		};
		$response = $this->check(Message::decode($data),$query);
		if($response->truncated and $server['scheme'] === 'udp'){
			$this->stats['truncated']++;
			$response = $this->check(Message::decode($this->stream($server,$wire,false,$cancellation)),$query);
		}
		return $response;
	}
	private function check(Message $response,Message $query) : Message {
		$asked = $query->questions[0];
		$echoed = $response->questions[0] ?? null;
		if($response->response === false or $response->id !== $query->id){
			throw new DnsError('The DNS response does not belong to the query');
		} else if(is_null($echoed) or $echoed['name'] !== $asked['name'] or $echoed['type'] !== $asked['type']){
			throw new DnsError('The DNS response answers a different question');
		}
		return $response;
	}
	private function address(array $server,? Cancellation $cancellation) : string {
		$host = $server['host'];
		if(filter_var($host,FILTER_VALIDATE_IP)){
			return $host;
		}
		$name = strtolower($host);
		$known = $this->bootstrap[$name] ?? $this->hosts[$name] ?? null;
		if(is_null($known) === false){
			return current((array) $known);
		}
		$plain = array_values(array_filter(array_map(static fn(array $server) : ? string => filter_var($server['host'],FILTER_VALIDATE_IP) ? $server['scheme'].'://'.(str_contains($server['host'],chr(58)) ? chr(91).$server['host'].chr(93) : $server['host']).chr(58).$server['port'].(is_null($server['name']) ? strval(null) : chr(35).$server['name']) : null,$this->servers)));
		$this->bootstrapper ??= new self($plain ?: (self::system()['servers'] ?: self::FALLBACK),$this->timeout,$this->attempts,array(),hosts : false);
		return current($this->bootstrapper->resolve($name,null,$cancellation));
	}
	private function datagram(array $server,string $wire,int $id,? Cancellation $cancellation) : string {
		$address = $this->address($server,$cancellation);
		$socket = new StreamSocket(str_contains($address,chr(58)) ? AF_INET6 : AF_INET,SOCK_DGRAM,SOL_UDP);
		try {
			if($socket->connect($address,$server['port'],$this->timeout,$cancellation) === false or $socket->write($wire,$this->timeout,0,$cancellation) === false){
				throw new DnsError('Could not reach the DNS server '.$address);
			}
			$deadline = microtime(true) + $this->timeout;
			while(true){
				$remaining = $deadline - microtime(true);
				if($remaining <= 0){
					throw new TimeoutError('The DNS server '.$address.' did not answer in time');
				}
				try {
					$data = $socket->read(null,$remaining,0,$cancellation);
				} catch(TimeoutError $error){
					$cancellation?->throwIfCancelled();
					throw new TimeoutError('The DNS server '.$address.' did not answer in time',0,$error);
				}
				if($data === false){
					throw new DnsError('The DNS server '.$address.' is not reachable');
				} else if(strlen($data) >= 12 and unpack('n',$data)[1] === $id){
					return $data;
				}
			}
		} finally {
			$socket->close();
		}
	}
	private function stream(array $server,string $wire,bool $encrypted,? Cancellation $cancellation) : string {
		$address = $this->address($server,$cancellation);
		$socket = new StreamSocket(str_contains($address,chr(58)) ? AF_INET6 : AF_INET);
		$deadline = microtime(true) + $this->timeout;
		$remaining = static function() use($deadline,$address) : float {
			$left = $deadline - microtime(true);
			return $left > 0 ? $left : throw new TimeoutError('The DNS server '.$address.' did not answer in time');
		};
		try {
			if($socket->connect($address,$server['port'],$remaining(),$cancellation) === false){
				throw new DnsError('Could not connect to the DNS server '.$address);
			}
			if($encrypted){
				$context = clone ($this->tls ?? new TlsContext);
				$context->peerName ??= $server['name'];
				if(is_null($context->peerName)){
					$context->verifyPeerName = false;
				}
				$socket->setupTls($context,false,$remaining(),$cancellation);
			}
			if($socket->write(pack('n',strlen($wire)).$wire,$remaining(),0,$cancellation) === false){
				throw new DnsError('Could not send the query to the DNS server '.$address);
			}
			$buffer = strval(null);
			while(strlen($buffer) < 2 or strlen($buffer) < 2 + unpack('n',$buffer)[1]){
				$chunk = $socket->read(null,$remaining(),0,$cancellation);
				if($chunk === false){
					throw new DnsError('The DNS server '.$address.' closed the connection');
				}
				$buffer .= $chunk;
			}
			return substr($buffer,2,unpack('n',$buffer)[1]);
		} finally {
			$socket->close();
		}
	}
	private function https(array $server,string $wire,? Cancellation $cancellation) : string {
		if(is_null($this->http)){
			$host = strtolower($server['host']);
			$hosts = filter_var($host,FILTER_VALIDATE_IP) ? array() : array($host=>array($this->address($server,$cancellation)));
			$this->http = new \Tak\Asyncio\Http\Client(resolver : new self(array_values(self::FALLBACK),$this->timeout,1,array(),hosts : $hosts + $this->hosts),tls : $this->tls,timeout : $this->timeout,redirects : 0,cookies : false);
		}
		$response = $this->http->request('POST',$server['url'],array('content-type'=>'application/dns-message','accept'=>'application/dns-message'),$wire,cancellation : $cancellation);
		$body = $response->getBody()->buffer(65535);
		if($response->getStatus() !== 200){
			throw new DnsError('The DNS over HTTPS server answered with the status '.$response->getStatus());
		}
		return $body;
	}
	public function secure(string $name,int | string $type = Record::A,? Cancellation $cancellation = null) : array {
		$type = Record::type($type);
		$name = self::normalize($name);
		$response = $this->lookup($name,$type,$cancellation,true,true);
		$owners = array();
		foreach($response->answers as $record){
			$owners[$record->name][$record->type] []= $record;
		}
		$records = array();
		$target = $name;
		for($hop = 0;$hop < 8;$hop++){
			$sets = $owners[$target] ?? array();
			$signatures = $sets[Record::RRSIG] ?? array();
			if(isset($sets[$type])){
				$this->prove($sets[$type],$signatures,$cancellation);
				$records = $sets[$type];
				break;
			} else if(isset($sets[Record::CNAME])){
				$this->prove($sets[Record::CNAME],$signatures,$cancellation);
				$target = $sets[Record::CNAME][0]->data;
			} else {
				break;
			}
		}
		if(empty($records)){
			throw new DnsError('The DNSSEC validation of '.$name.' needs a signed positive answer , authenticated denial is not supported');
		}
		return $records;
	}
	private function prove(array $records,array $signatures,? Cancellation $cancellation,int $depth = 0) : void {
		$owner = current($records)->name;
		$type = current($records)->type;
		foreach($signatures as $signature){
			$signer = strtolower($signature->data['signer']);
			if($signature->data['typeCovered'] !== $type or ($signer !== strval(null) and $owner !== $signer and str_ends_with($owner,chr(46).$signer) === false)){
				continue;
			}
			if($type === Record::DNSKEY and $signer === $owner){
				$this->keys($signer,$cancellation,$depth + 1);
				return;
			}
			if(Dnssec::verify($records,$signature,$this->keys($signer,$cancellation,$depth + 1))){
				return;
			}
		}
		throw new DnsError('The DNSSEC signature of '.Record::label($type).' records of '.($owner === strval(null) ? chr(46) : $owner).' could not be verified');
	}
	private function keys(string $zone,? Cancellation $cancellation,int $depth) : array {
		if(array_key_exists($zone,$this->trusted) and $this->trusted[$zone][0] > microtime(true)){
			return $this->trusted[$zone][1];
		}
		if($depth > 32){
			throw new DnsError('The DNSSEC chain of trust is too deep');
		}
		$response = $this->lookup($zone,Record::DNSKEY,$cancellation,true,true);
		$keys = array_values(array_filter($response->answers,static fn(Record $record) : bool => $record->type === Record::DNSKEY and $record->name === $zone));
		$signatures = array_values(array_filter($response->answers,static fn(Record $record) : bool => $record->type === Record::RRSIG and $record->name === $zone and $record->data['typeCovered'] === Record::DNSKEY));
		if($zone === strval(null)){
			$anchors = $this->anchors;
		} else {
			$answer = $this->lookup($zone,Record::DS,$cancellation,true,true);
			$delegation = array_values(array_filter($answer->answers,static fn(Record $record) : bool => $record->type === Record::DS and $record->name === $zone));
			if(empty($delegation)){
				throw new DnsError('The zone '.$zone.' has no signed delegation , insecure zones can not be validated');
			}
			$this->prove($delegation,array_values(array_filter($answer->answers,static fn(Record $record) : bool => $record->type === Record::RRSIG and $record->name === $zone)),$cancellation,$depth);
			$anchors = array_map(static fn(Record $record) : array => $record->data,$delegation);
		}
		$entry = array_values(array_filter($keys,static function(Record $key) use($anchors) : bool {
			foreach($anchors as $anchor){
				if(Dnssec::matches($key,$anchor)){
					return true;
				}
			}
			return false;
		}));
		foreach($signatures as $signature){
			if(Dnssec::verify($keys,$signature,$entry)){
				$ttl = max(1,min($this->maxTtl,min(array_map(static fn(Record $record) : int => $record->ttl,$keys))));
				$this->trusted[$zone] = array(microtime(true) + $ttl,$keys);
				return $keys;
			}
		}
		throw new DnsError('The DNSKEY records of '.($zone === strval(null) ? chr(46) : $zone).' are not signed by a trusted key');
	}
	public function clear() : void {
		$this->cache = array();
		$this->trusted = array();
	}
	public function getServers() : array {
		return array_map(static fn(array $server) : string => $server['url'] ?? $server['scheme'].'://'.(str_contains($server['host'],chr(58)) ? chr(91).$server['host'].chr(93) : $server['host']).chr(58).$server['port'],$this->servers);
	}
	public function getSearch() : array {
		return $this->search;
	}
	public function getStats() : array {
		return $this->stats + array('cached'=>count($this->cache),'pending'=>count($this->pending));
	}
	public function getCapabilities() : array {
		return array(
			'source'=>$this->source,
			'transports'=>array('udp'=>true,'tcp'=>true,'tls'=>extension_loaded('openssl'),'https'=>extension_loaded('openssl')),
			'edns'=>$this->udpSize > 0,
			'cache'=>$this->cacheSize > 0,
			'dnssec'=>array(
				'request'=>$this->udpSize > 0,
				'upstream'=>true,
				'validation'=>empty(Dnssec::supported()) ? 'none' : 'positive answers',
				'denial'=>false,
				'algorithms'=>array_values(Dnssec::supported())
			)
		);
	}
}

?>
