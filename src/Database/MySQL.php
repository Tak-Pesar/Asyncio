<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Database;

use Tak\Asyncio\Database\Errors\ConnectionError;

use Tak\Asyncio\Database\Errors\AuthenticationError;

use Tak\Asyncio\Database\Errors\ProtocolError;

use Tak\Asyncio\Database\Errors\QueryError;

use Tak\Asyncio\Database\Errors\UnsupportedError;

final class MySQL extends Sql {
	private const int CLIENT_LONG_PASSWORD = 0x1;
	private const int CLIENT_FOUND_ROWS = 0x2;
	private const int CLIENT_LONG_FLAG = 0x4;
	private const int CLIENT_CONNECT_WITH_DB = 0x8;
	private const int CLIENT_PROTOCOL_41 = 0x200;
	private const int CLIENT_SSL = 0x800;
	private const int CLIENT_TRANSACTIONS = 0x2000;
	private const int CLIENT_SECURE_CONNECTION = 0x8000;
	private const int CLIENT_MULTI_STATEMENTS = 0x10000;
	private const int CLIENT_MULTI_RESULTS = 0x20000;
	private const int CLIENT_PS_MULTI_RESULTS = 0x40000;
	private const int CLIENT_PLUGIN_AUTH = 0x80000;
	private const int CLIENT_CONNECT_ATTRS = 0x100000;
	private const int CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA = 0x200000;
	private const int CLIENT_DEPRECATE_EOF = 0x1000000;

	private const int COM_QUIT = 0x01;
	private const int COM_QUERY = 0x03;
	private const int COM_PING = 0x0e;
	private const int COM_STMT_PREPARE = 0x16;
	private const int COM_STMT_EXECUTE = 0x17;
	private const int COM_STMT_CLOSE = 0x19;

	private const int STATUS_IN_TRANSACTION = 0x1;
	private const int STATUS_MORE_RESULTS = 0x8;

	private const int MAX_PACKET = 0xffffff;

	private int $sequence = 0;
	private int $received = 0;
	private int $capabilities = 0;
	private int $status = 0;
	private int $threadId = 0;
	private string $serverVersion;
	private array $statements = array();

	public function getServerVersion() : string {
		return isset($this->serverVersion) ? $this->serverVersion : strval(null);
	}
	public function getThreadId() : int {
		return $this->threadId;
	}
	public function isMariaDB() : bool {
		return str_contains(strtolower($this->getServerVersion()),'mariadb');
	}
	public function inTransaction() : bool {
		return boolval($this->status & self::STATUS_IN_TRANSACTION);
	}
	protected function beginning(? string $isolation) : array {
		return is_null($isolation) ? array('START TRANSACTION') : array('SET TRANSACTION ISOLATION LEVEL '.$isolation,'START TRANSACTION');
	}
	protected function handshake() : void {
		$this->statements = array();
		$this->status = 0;
		$packet = $this->receive();
		if(ord($packet[0]) === 0xff){
			throw new ConnectionError($this->error($packet)->getMessage());
		}
		if(ord($packet[0]) !== 10){
			throw new ProtocolError('Unsupported MySQL protocol version '.ord($packet[0]));
		}
		$end = intval(strpos($packet,chr(0),1));
		$this->serverVersion = substr($packet,1,$end - 1);
		$offset = $end + 1;
		$this->threadId = unpack('V',$packet,$offset)[1];
		$nonce = substr($packet,$offset + 4,8);
		$offset += 13;
		$capabilities = unpack('v',$packet,$offset)[1];
		$offset += 2;
		$plugin = 'mysql_native_password';
		if(strlen($packet) > $offset){
			$capabilities |= unpack('v',$packet,$offset + 3)[1] << 16;
			$length = ord($packet[$offset + 5]);
			$offset += 16;
			if($capabilities & self::CLIENT_SECURE_CONNECTION){
				$length = max(13,$length - 8);
				$nonce .= substr($packet,$offset,$length);
				$offset += $length;
			}
			if($capabilities & self::CLIENT_PLUGIN_AUTH){
				$end = strpos($packet,chr(0),$offset);
				$plugin = $end === false ? substr($packet,$offset) : substr($packet,$offset,$end - $offset);
			}
		}
		$nonce = substr($nonce,0,20);
		if(($capabilities & self::CLIENT_PROTOCOL_41) === 0){
			throw new ProtocolError('The server does not support the MySQL 4.1 protocol');
		}
		$config = $this->config;
		$flags = self::CLIENT_LONG_PASSWORD | self::CLIENT_LONG_FLAG | self::CLIENT_PROTOCOL_41 | self::CLIENT_TRANSACTIONS | self::CLIENT_SECURE_CONNECTION | self::CLIENT_MULTI_RESULTS | self::CLIENT_PS_MULTI_RESULTS | self::CLIENT_PLUGIN_AUTH | self::CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA | self::CLIENT_DEPRECATE_EOF | self::CLIENT_CONNECT_ATTRS;
		$flags |= is_null($config->database) ? 0 : self::CLIENT_CONNECT_WITH_DB;
		$flags |= $config->flag('multi_statements') ? self::CLIENT_MULTI_STATEMENTS : 0;
		$flags |= $config->flag('found_rows') ? self::CLIENT_FOUND_ROWS : 0;
		$flags &= $capabilities | self::CLIENT_LONG_PASSWORD | self::CLIENT_PROTOCOL_41;
		$collation = intval($config->option('collation',45));
		if(is_null($config->tls) === false){
			if(($capabilities & self::CLIENT_SSL) === 0){
				throw new ConnectionError('The server does not support TLS');
			}
			$flags |= self::CLIENT_SSL;
			$this->send(pack('VVC',$flags,self::MAX_PACKET,$collation).str_repeat(chr(0),23));
			$this->stream->encrypt();
		}
		$this->capabilities = $flags;
		$username = strval($config->username);
		$password = strval($config->password);
		$response = pack('VVC',$flags,self::MAX_PACKET,$collation).str_repeat(chr(0),23).$username.chr(0);
		$scramble = $this->scramble($plugin,$password,$nonce);
		$response .= self::length(strlen($scramble)).$scramble;
		if($flags & self::CLIENT_CONNECT_WITH_DB){
			$response .= $config->database.chr(0);
		}
		$response .= $plugin.chr(0);
		if($flags & self::CLIENT_CONNECT_ATTRS){
			$attributes = strval(null);
			foreach(array('_client_name'=>'asyncio','_pid'=>strval(getmypid())) as $key => $value){
				$attributes .= self::length(strlen($key)).$key.self::length(strlen($value)).$value;
			}
			$response .= self::length(strlen($attributes)).$attributes;
		}
		$this->send($response);
		while(true){
			$packet = $this->receive();
			$header = ord($packet[0]);
			if($header === 0x00){
				$this->ok($packet);
				break;
			} else if($header === 0xff){
				$error = $this->error($packet);
				throw new AuthenticationError($error->getMessage(),$error->getCode(),$error);
			} else if($header === 0xfe){
				$end = strpos($packet,chr(0),1);
				if($end === false){
					throw new UnsupportedError('The server asked for the legacy authentication protocol');
				}
				$plugin = substr($packet,1,$end - 1);
				$nonce = substr($packet,$end + 1);
				$nonce = str_ends_with($nonce,chr(0)) ? substr($nonce,0,-1) : $nonce;
				$this->send($this->scramble($plugin,$password,$nonce));
			} else if($header === 0x01){
				$data = substr($packet,1);
				if($plugin === 'caching_sha2_password' and $data === chr(3)){
					continue;
				} else if($plugin === 'caching_sha2_password' and $data === chr(4)){
					if($this->stream->isEncrypted() or $this->stream->isLocal()){
						$this->send($password.chr(0));
					} else {
						$this->send(chr(2));
					}
				} else if(in_array($plugin,array('caching_sha2_password','sha256_password'),true)){
					$this->send($this->encrypt($password,$nonce,$data));
				} else {
					throw new ProtocolError('Unexpected authentication data for the plugin '.$plugin);
				}
			} else {
				throw new ProtocolError('Unexpected packet during the authentication');
			}
		}
		$charset = $config->option('charset');
		if(is_string($charset) and preg_match('/^[A-Za-z0-9_]+$/',$charset)){
			iterator_count($this->rows('SET NAMES '.$charset,array(),false));
		}
	}
	private function scramble(string $plugin,string $password,string $nonce) : string {
		switch($plugin){
			case 'mysql_native_password':
				if($password === strval(null)){
					return strval(null);
				}
				$hash = sha1($password,true);
				return $hash ^ sha1($nonce.sha1($hash,true),true);
			case 'caching_sha2_password':
				if($password === strval(null)){
					return strval(null);
				}
				$hash = hash('sha256',$password,true);
				return $hash ^ hash('sha256',hash('sha256',$hash,true).$nonce,true);
			case 'sha256_password':
				if($password === strval(null)){
					return chr(0);
				} else if($this->stream->isEncrypted() or $this->stream->isLocal()){
					return $password.chr(0);
				} else {
					return chr(1);
				}
			case 'mysql_clear_password':
				if($this->stream->isEncrypted() or $this->stream->isLocal()){
					return $password.chr(0);
				}
				throw new AuthenticationError('The plugin mysql_clear_password is only allowed over TLS or a unix socket');
			default:
				throw new UnsupportedError('The authentication plugin '.$plugin.' is not supported');
		}
	}
	private function encrypt(string $password,string $nonce,string $key) : string {
		if(function_exists('openssl_public_encrypt') === false){
			throw new UnsupportedError('The openssl extension is needed to authenticate without TLS');
		}
		$plain = $password.chr(0);
		$plain ^= str_pad(strval(null),strlen($plain),$nonce);
		if(@openssl_public_encrypt($plain,$encrypted,$key,OPENSSL_PKCS1_OAEP_PADDING) === false){
			throw new AuthenticationError('Could not encrypt the password with the public key of the server');
		}
		return $encrypted;
	}
	protected function rows(string $sql,array $parameters,bool $prepared) : \Generator {
		if($prepared){
			$statement = $this->statement($sql);
			if(count($parameters) !== $statement['parameters']){
				throw new \InvalidArgumentException('The query expects '.$statement['parameters'].' parameters , '.count($parameters).' given');
			}
			$this->command(self::COM_STMT_EXECUTE,pack('VCV',$statement['id'],0,1).$this->encode($parameters));
		} else {
			$this->command(self::COM_QUERY,$sql);
		}
		$deprecated = boolval($this->capabilities & self::CLIENT_DEPRECATE_EOF);
		do {
			$packet = $this->receive();
			$header = ord($packet[0]);
			if($header === 0xff){
				if($this->received === 0){
					$this->stream->close();
					throw new ConnectionError('The server closed the connection , '.$this->error($packet)->getMessage());
				}
				$this->status &= ~ self::STATUS_MORE_RESULTS;
				throw $this->error($packet,$sql);
			} else if($header === 0x00){
				yield 'result' => $this->ok($packet);
			} else if($header === 0xfb){
				$this->send(strval(null));
				$this->receive();
				$this->status &= ~ self::STATUS_MORE_RESULTS;
				throw new UnsupportedError('LOAD DATA LOCAL INFILE is not supported');
			} else {
				$offset = 0;
				$count = self::integer($packet,$offset);
				$names = array();
				$types = array();
				for($i = 0;$i < $count;$i++){
					list($names[$i],$types[$i]) = $this->column($this->receive());
				}
				if($deprecated === false){
					$this->receive();
				}
				yield 'columns' => $names;
				while(true){
					$packet = $this->receive();
					$first = ord($packet[0]);
					if($first === 0xfe and strlen($packet) < ($deprecated ? self::MAX_PACKET : 9)){
						if($deprecated){
							$this->ok($packet);
						} else {
							$this->status = unpack('v',$packet,3)[1];
						}
						break;
					} else if($first === 0xff){
						$this->status &= ~ self::STATUS_MORE_RESULTS;
						throw $this->error($packet,$sql);
					}
					yield 'row' => $prepared ? $this->binary($packet,$names,$types) : $this->text($packet,$names,$types);
				}
				yield 'result' => array(0,null,null);
			}
		} while($this->status & self::STATUS_MORE_RESULTS);
	}
	protected function describe(string $sql) : void {
		$this->statement($sql);
	}
	protected function forget(string $sql) : void {
		if(array_key_exists($sql,$this->statements)){
			$this->command(self::COM_STMT_CLOSE,pack('V',$this->statements[$sql]['id']));
			unset($this->statements[$sql]);
		}
	}
	protected function probe() : void {
		$this->command(self::COM_PING);
		$packet = $this->receive();
		if(ord($packet[0]) === 0xff){
			throw $this->error($packet);
		}
		$this->ok($packet);
	}
	protected function quit() : void {
		$this->command(self::COM_QUIT);
	}
	protected function interrupt() : void {
		$killer = new self($this->config);
		try {
			$killer->query('KILL QUERY '.$this->threadId);
		} finally {
			$killer->close();
		}
	}
	private function statement(string $sql) : array {
		if(array_key_exists($sql,$this->statements)){
			return $this->statements[$sql];
		}
		$this->command(self::COM_STMT_PREPARE,$sql);
		$packet = $this->receive();
		if(ord($packet[0]) === 0xff){
			throw $this->error($packet,$sql);
		}
		$statement = unpack('Cstatus/Vid/vcolumns/vparameters',$packet);
		$deprecated = boolval($this->capabilities & self::CLIENT_DEPRECATE_EOF);
		foreach(array($statement['parameters'],$statement['columns']) as $count){
			for($i = 0;$i < $count;$i++){
				$this->receive();
			}
			if($count > 0 and $deprecated === false){
				$this->receive();
			}
		}
		$limit = max(1,intval($this->config->option('statement_cache',256)));
		while(count($this->statements) >= $limit){
			$this->forget(strval(array_key_first($this->statements)));
		}
		return $this->statements[$sql] = $statement;
	}
	private function encode(array $parameters) : string {
		$count = count($parameters);
		if($count === 0){
			return strval(null);
		}
		$bitmap = str_repeat(chr(0),($count + 7) >> 3);
		$types = strval(null);
		$values = strval(null);
		foreach(array_values($parameters) as $index => $value){
			if(is_null($value)){
				$bitmap[$index >> 3] = chr(ord($bitmap[$index >> 3]) | (1 << ($index & 7)));
				$types .= chr(0x06).chr(0);
			} else if(is_int($value)){
				$types .= chr(0x08).chr(0);
				$values .= pack('P',$value);
			} else if(is_float($value)){
				$types .= chr(0x05).chr(0);
				$values .= pack('e',$value);
			} else if(is_bool($value)){
				$types .= chr(0x01).chr(0);
				$values .= chr(intval($value));
			} else {
				if($value instanceof \DateTimeInterface){
					$value = $value->format('Y-m-d H:i:s.u');
				} else if($value instanceof \BackedEnum){
					$value = strval($value->value);
				} else if(is_array($value) or (is_object($value) and $value instanceof \Stringable === false)){
					$value = json_encode($value,JSON_THROW_ON_ERROR | JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES);
				} else {
					$value = strval($value);
				}
				$types .= chr(0xfd).chr(0);
				$values .= self::length(strlen($value)).$value;
			}
		}
		return $bitmap.chr(1).$types.$values;
	}
	private function column(string $packet) : array {
		$offset = 0;
		for($i = 0;$i < 4;$i++){
			$offset += self::integer($packet,$offset);
		}
		$length = self::integer($packet,$offset);
		$name = substr($packet,$offset,$length);
		$offset += $length;
		$offset += self::integer($packet,$offset);
		$definition = unpack('vcharset/Vlength/Ctype/vflags',$packet,$offset + 1);
		return array($name,$definition['type'] | (($definition['flags'] & 0x20) << 3));
	}
	private function text(string $packet,array $names,array $types) : array {
		$row = array();
		$offset = 0;
		foreach($types as $index => $type){
			$length = ord($packet[$offset++]);
			if($length === 0xfb){
				$row[$names[$index]] = null;
				continue;
			} else if($length >= 0xfc){
				$offset--;
				$length = self::integer($packet,$offset);
			}
			$value = substr($packet,$offset,$length);
			$offset += $length;
			switch($type & 0xff){
				case 1:
				case 2:
				case 3:
				case 9:
				case 13:
					$value = intval($value);
					break;
				case 8:
					$number = intval($value);
					$value = strval($number) === $value ? $number : $value;
					break;
				case 4:
				case 5:
					$value = floatval($value);
					break;
			}
			$row[$names[$index]] = $value;
		}
		return $row;
	}
	private function binary(string $packet,array $names,array $types) : array {
		$row = array();
		$count = count($types);
		$offset = 1 + (($count + 9) >> 3);
		foreach($types as $index => $type){
			if(ord($packet[1 + (($index + 2) >> 3)]) & (1 << (($index + 2) & 7))){
				$row[$names[$index]] = null;
				continue;
			}
			$unsigned = boolval($type & 0x100);
			switch($type & 0xff){
				case 1:
					$value = ord($packet[$offset++]);
					$value = ($unsigned or $value < 0x80) ? $value : $value - 0x100;
					break;
				case 2:
				case 13:
					$value = unpack('v',$packet,$offset)[1];
					$value = ($unsigned or $value < 0x8000) ? $value : $value - 0x10000;
					$offset += 2;
					break;
				case 3:
				case 9:
					$value = unpack('V',$packet,$offset)[1];
					$value = ($unsigned or $value < 0x80000000) ? $value : $value - 0x100000000;
					$offset += 4;
					break;
				case 8:
					$value = unpack('P',$packet,$offset)[1];
					$value = ($unsigned and $value < 0) ? sprintf('%u',$value) : $value;
					$offset += 8;
					break;
				case 4:
					$value = floatval(sprintf('%.7G',unpack('g',$packet,$offset)[1]));
					$offset += 4;
					break;
				case 5:
					$value = unpack('e',$packet,$offset)[1];
					$offset += 8;
					break;
				case 7:
				case 10:
				case 12:
				case 14:
					$length = ord($packet[$offset++]);
					$parts = $length >= 4 ? unpack('vyear/Cmonth/Cday',$packet,$offset) : array('year'=>0,'month'=>0,'day'=>0);
					$value = sprintf('%04d-%02d-%02d',$parts['year'],$parts['month'],$parts['day']);
					if(($type & 0xff) !== 10){
						$parts = $length >= 7 ? unpack('Chour/Cminute/Csecond',$packet,$offset + 4) : array('hour'=>0,'minute'=>0,'second'=>0);
						$value .= sprintf(' %02d:%02d:%02d',$parts['hour'],$parts['minute'],$parts['second']);
						if($length >= 11){
							$value .= sprintf('.%06d',unpack('V',$packet,$offset + 7)[1]);
						}
					}
					$offset += $length;
					break;
				case 11:
					$length = ord($packet[$offset++]);
					if($length >= 8){
						$parts = unpack('Cnegative/Vdays/Chour/Cminute/Csecond',$packet,$offset);
						$value = sprintf('%s%02d:%02d:%02d',$parts['negative'] ? chr(45) : strval(null),$parts['days'] * 24 + $parts['hour'],$parts['minute'],$parts['second']);
						if($length >= 12){
							$value .= sprintf('.%06d',unpack('V',$packet,$offset + 8)[1]);
						}
					} else {
						$value = '00:00:00';
					}
					$offset += $length;
					break;
				default:
					$length = self::integer($packet,$offset);
					$value = substr($packet,$offset,intval($length));
					$offset += $length;
					break;
			}
			$row[$names[$index]] = $value;
		}
		return $row;
	}
	private function ok(string $packet) : array {
		$offset = 1;
		$affected = self::integer($packet,$offset);
		$insert = self::integer($packet,$offset);
		$this->status = strlen($packet) >= $offset + 2 ? unpack('v',$packet,$offset)[1] : 0;
		$info = substr($packet,$offset + 4);
		return array(intval($affected),$insert === 0 ? null : $insert,$info === strval(null) ? null : $info);
	}
	private function error(string $packet,? string $sql = null) : QueryError {
		$code = unpack('v',$packet,1)[1];
		if(strlen($packet) > 3 and $packet[3] === chr(35)){
			return new QueryError(substr($packet,9),$code,substr($packet,4,5),$sql);
		} else {
			return new QueryError(substr($packet,3),$code,null,$sql);
		}
	}
	private function command(int $command,string $payload = '') : void {
		$this->sequence = 0;
		$this->send(chr($command).$payload);
	}
	private function send(string $payload) : void {
		$length = strlen($payload);
		if($length < self::MAX_PACKET){
			$data = substr(pack('V',$length),0,3).chr($this->sequence).$payload;
			$this->sequence = ($this->sequence + 1) & 0xff;
		} else {
			$data = strval(null);
			$offset = 0;
			do {
				$chunk = substr($payload,$offset,self::MAX_PACKET);
				$data .= substr(pack('V',strlen($chunk)),0,3).chr($this->sequence).$chunk;
				$this->sequence = ($this->sequence + 1) & 0xff;
				$offset += self::MAX_PACKET;
			} while(strlen($chunk) === self::MAX_PACKET);
		}
		$this->stream->write($data);
	}
	private function receive() : string {
		$header = unpack('V',$this->stream->read(4))[1];
		$length = $header & 0xffffff;
		$this->received = $header >> 24;
		$this->sequence = ($this->received + 1) & 0xff;
		$payload = $length > 0 ? $this->stream->read($length) : strval(null);
		while($length === self::MAX_PACKET){
			$header = unpack('V',$this->stream->read(4))[1];
			$length = $header & 0xffffff;
			$this->sequence = (($header >> 24) + 1) & 0xff;
			$payload .= $length > 0 ? $this->stream->read($length) : strval(null);
		}
		if($payload === strval(null)){
			throw new ProtocolError('Empty packet received from the server');
		}
		return $payload;
	}
	private static function integer(string $data,int &$offset) : ? int {
		$first = ord($data[$offset++]);
		if($first < 0xfb){
			return $first;
		} else if($first === 0xfc){
			$offset += 2;
			return unpack('v',$data,$offset - 2)[1];
		} else if($first === 0xfd){
			$offset += 3;
			return unpack('V',substr($data,$offset - 3,3).chr(0))[1];
		} else if($first === 0xfe){
			$offset += 8;
			return unpack('P',$data,$offset - 8)[1];
		} else {
			return null;
		}
	}
	private static function length(int $length) : string {
		if($length < 0xfb){
			return chr($length);
		} else if($length < 0x10000){
			return chr(0xfc).pack('v',$length);
		} else if($length < 0x1000000){
			return chr(0xfd).substr(pack('V',$length),0,3);
		} else {
			return chr(0xfe).pack('P',$length);
		}
	}
}

?>