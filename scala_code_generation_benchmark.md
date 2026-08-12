## BÁO CÁO

## Nghiên cứu xây dựng bộ Benchmark đánh giá khả năng lập trình Scala


## Mục lục


## Tóm tắt Nội dung

Các benchmark đánh giá khả năng sinh mã nguồn của mô hình ngôn ngữ lớn hiện nay chủ yếu tập trung vào bài toán lập trình thi đấu hoặc thao tác dữ liệu trên các tập dữ liệu quy mô nhỏ. Trong khi đó, các hệ thống dữ liệu vận hành trong môi trường sản phẩm phải xử lý nhiều vấn đề đặc thù như dữ liệu luồng, dữ liệu đến trễ, mất cân bằng tải và các ràng buộc tài nguyên của hệ thống phân tán. Những yếu tố này vẫn chưa được phản ánh đầy đủ trong các bộ benchmark hiện có.

Báo cáo này đề xuất ScalaCodeBench, một khung đánh giá dành cho các tác vụ Big Data Engineering trên hệ sinh thái Scala và Apache Spark. Thay vì xây dựng bài toán từ các đoạn mã nguồn thu thập trực tiếp, ScalaCodeBench sử dụng tập logic mẫu kết hợp với cơ chế biến đổi tự động bằng mô hình ngôn ngữ để tạo ra các bài toán mới nhưng vẫn duy trì được phạm vi đánh giá mong muốn.

Một thành phần trung tâm của hệ thống là cơ chế Property-based Data Specification. Trong phương pháp này, benchmark không lưu trữ dữ liệu kiểm thử dưới dạng các tập dữ liệu cố định mà mô tả dữ liệu thông qua các thuộc tính và quy luật phân phối. Từ các đặc tả đó, hệ thống có thể sinh ra nhiều bộ dữ liệu khác nhau, đồng thời chủ động tạo ra các hiện tượng thường gặp trong thực tế như phân phối lệch, dữ liệu đến trễ hoặc tỷ lệ giá trị thiếu cao.

Việc đánh giá được thực hiện trên hai khía cạnh. Thứ nhất là tính đúng đắn của chương trình thông qua việc so sánh kết quả với một pipeline tham chiếu trên cùng dữ liệu đầu vào. Thứ hai là chất lượng thực thi của lời giải thông qua các chỉ số vận hành thu thập từ môi trường Spark giới hạn tài nguyên. Cách tiếp cận này cho phép đánh giá đồng thời khả năng sinh mã đúng chức năng và khả năng tạo ra các giải pháp phù hợp với yêu cầu vận hành của hệ thống dữ liệu quy mô lớn.


## 1. Khoảng cách giữa Benchmark Code Generation và Data Engineering thực tế

Sự phát triển của các mô hình ngôn ngữ lớn đã thúc đẩy sự xuất hiện của nhiều công cụ hỗ trợ lập trình tự động. Song song với đó, các benchmark đánh giá năng lực sinh mã nguồn ngày càng đóng vai trò quan trọng trong việc đo lường và so sánh các mô hình. Tuy nhiên, phần lớn các benchmark hiện nay được xây dựng cho các tác vụ lập trình thi đấu hoặc xử lý dữ liệu ở quy mô nhỏ, trong khi các yêu cầu đặc thù của hệ thống dữ liệu phân tán vẫn chưa được phản ánh đầy đủ.

## 1.1. Hạn chế của các benchmark hiện tại

Nhiều benchmark phổ biến đánh giá khả năng sinh mã thông qua việc thực hiện đúng các phép biến đổi dữ liệu hoặc sử dụng đúng API thư viện [3, 4]. Cách tiếp cận này phù hợp để đo lường tính đúng đắn chức năng (functional correctness), nhưng chưa đủ để phản ánh năng lực giải quyết các bài toán Data Engineering trong môi trường production. [URL 🔗](#page-0)

Trong thực tế, các hệ thống dữ liệu quy mô lớn thường phải xử lý dữ liệu luồng liên tục, dữ liệu đến không theo thứ tự thời gian, sự thay đổi của lược đồ dữ liệu và các hiện tượng mất cân bằng tải. Một lời giải có thể tạo ra kết quả đúng trên một tập dữ liệu kiểm thử nhỏ nhưng vẫn gặp vấn đề khi triển khai trong môi trường phân tán do chi phí shuffle lớn, sử dụng bộ nhớ không hiệu quả hoặc khả năng chịu lỗi kém.

Do đó, việc đánh giá năng lực năng lực sinh mã cho Data Engineering không nên chỉ giới hạn ở việc kiểm tra kết quả đầu ra, mà cần xem xét cả hành vi thực thi của chương trình trong các điều kiện dữ liệu và tài nguyên gần với môi trường thực tế.

## 1.2. Mục tiêu và đóng góp của nghiên cứu

Nghiên cứu này đề xuất ScalaCodeBench, một khung đánh giá dành cho các tác vụ Big Data Engineering trên hệ sinh thái Scala và Apache Spark. Mục tiêu của ScalaCodeBench là mở rộng phạm vi đánh giá từ tính đúng đắn chức năng sang khả năng xử lý các đặc


trưng của hệ thống dữ liệu phân tán.

Các đóng góp chính của nghiên cứu bao gồm:

- 1. Đề xuất một phân loại bài toán gồm nhiều cấp độ, tách biệt giữa năng lực sinh logic xử lý dữ liệu và năng lực lập luận về hệ thống dữ liệu phân tán.

- 2. Xây dựng cơ chế sinh dữ liệu kiểm thử dựa trên Property-based Data Specification, cho phép tự động tạo ra nhiều kịch bản dữ liệu chứa các hiện tượng thường gặp trong thực tế như dữ liệu lệch phân phối, dữ liệu đến trễ, giá trị thiếu hoặc thay đổi lược đồ.

- 3. Bổ sung chiều đánh giá về hành vi thực thi bằng cách thu thập các chỉ số vận hành (telemetry metrics) trong môi trường Spark giới hạn tài nguyên, qua đó đo lường không chỉ tính đúng đắn của kết quả mà còn các đặc tính liên quan đến hiệu năng và khả năng mở rộng.

## 2. Xu hướng ”tiến hóa” của benchmark

Sự phát triển của các Benchmark Code Generation trong những năm gần đây phản ánh nỗ lực liên tục của cộng đồng nghiên cứu nhằm xây dựng các thước đo ngày càng sát với năng lực thực tế của mô hình. Tuy nhiên, quá trình tiến hóa này cũng bộc lộ những thách thức mới liên quan đến chất lượng dữ liệu đánh giá và khả năng khái quát hóa của benchmark.

## 2.1. Từ benchmark tĩnh đến benchmark động

Các benchmark thế hệ đầu như HumanEval [1] và MBPP [2] được xây dựng từ tập bài toán cố định cùng bộ kiểm thử thủ công. Chúng đóng vai trò quan trọng trong việc chuẩn hóa đánh giá năng lực sinh mã nguồn, nhưng dần trở nên bão hòa khi các mô hình mới đạt điểm số rất cao. [URL 🔗](#page-0)

Một nguyên nhân thường được thảo luận là hiện tượng data contamination, khi các bài toán hoặc lời giải xuất hiện trong dữ liệu huấn luyện của mô hình. Để giảm thiểu rủi ro này, các benchmark thế hệ mới như LiveCodeBench [5] và SWE-bench [6] được xây dựng [URL 🔗](#page-0)


từ các nguồn dữ liệu liên tục cập nhật hoặc các tác vụ phần mềm thực tế. Cách tiếp cận này giúp tăng độ mới của dữ liệu và giảm khả năng ghi nhớ trực tiếp từ tập huấn luyện.

Tuy nhiên, phần lớn các benchmark hiện tại vẫn tập trung vào các bài toán thuật toán, sửa lỗi phần mềm hoặc sử dụng API, trong khi các đặc trưng của hệ thống dữ liệu phân tán vẫn chưa được đánh giá một cách có hệ thống.

## 2.2. Thách thức trong việc xây dựng benchmark cho Data Engineering

Một hướng tiếp cận tự nhiên là thu thập trực tiếp các pipeline Spark hoặc Data Engineering từ các kho mã nguồn thực tế. Mặc dù cách làm này giúp phản ánh các tình huống triển khai ngoài thực tế, nó cũng gặp nhiều hạn chế.

Thứ nhất, nhiều pipeline sản xuất được xây dựng dựa trên các mẫu kiến trúc lặp lại, làm tăng nguy cơ mô hình khai thác các khuôn mẫu đã xuất hiện trong dữ liệu huấn luyện. Thứ hai, mã nguồn thực tế thường phụ thuộc vào hạ tầng, thư viện hoặc quy ước nội bộ của từng tổ chức, gây khó khăn cho việc chuẩn hóa và tái sử dụng trong một benchmark công khai. Cuối cùng, việc thu thập dữ liệu từ các kho mã nguồn không đảm bảo khả năng kiểm soát độ khó, độ đa dạng và mức độ bao phủ của các tình huống kiểm thử.

Những hạn chế này cho thấy việc xây dựng benchmark cho Data Engineering không chỉ là bài toán thu thập dữ liệu, mà còn là bài toán thiết kế không gian nhiệm vụ đánh giá.

## 2.3. Hướng tiếp cận của ScalaCodeBench

Dựa trên các quan sát trên, ScalaCodeBench lựa chọn cách tiếp cận tổng hợp thay vì phụ thuộc hoàn toàn vào các nguồn mã nguồn có sẵn. Hệ thống sử dụng tập mẫu tác vụ (task templates) kết hợp với cơ chế biến đổi tự động và sinh ràng buộc dữ liệu để tạo ra các bài toán mới nhưng vẫn bảo toàn các đặc tính cốt lõi của hệ thống dữ liệu phân tán.

Cách tiếp cận này cho phép kiểm soát đồng thời ba yêu cầu quan trọng: tính mới của dữ liệu đánh giá, khả năng mở rộng quy mô benchmark và khả năng tạo ra các trường hợp kiểm thử phản ánh những hiện tượng thường gặp trong môi trường Data Engineering thực


tế.

## 3. Khung năng lực đánh giá cho Big Data Code Generation

Một khó khăn cơ bản trong việc xây dựng benchmark cho Big Data là sự khác biệt giữa tính đúng đắn của chương trình và tính phù hợp của giải pháp trong môi trường phân tán. Một đoạn mã có thể tạo ra kết quả chính xác trên dữ liệu nhỏ nhưng không thể vận hành hiệu quả khi khối lượng dữ liệu tăng lên hoặc khi xuất hiện các đặc tính bất thường của hệ thống như Data Skew, Late Events hay giới hạn tài nguyên.

Do đó, nghiên cứu này đề xuất tách việc đánh giá thành hai lớp năng lực độc lập: Logic Generation và Data Engineering Reasoning.

## 3.1. Logic Generation

Logic Generation phản ánh khả năng chuyển đổi yêu cầu nghiệp vụ thành mã nguồn Scala/Spark đúng chức năng. Ở cấp độ này, mô hình cần hiểu các phép biến đổi dữ liệu và sử dụng đúng API của hệ sinh thái Spark.

Các tác vụ điển hình bao gồm:

- Chuyển đổi và làm sạch dữ liệu.

- Thực hiện Join, Filter, Aggregation.

- Xử lý Schema và kiểu dữ liệu.

- Xây dựng các Pipeline Batch hoặc Streaming cơ bản.

Việc đánh giá được thực hiện thông qua kiểm thử chức năng (functional testing). Mã nguồn sinh ra phải biên dịch thành công và tạo ra kết quả đầu ra tương đương với đáp án tham chiếu trên tập dữ liệu kiểm thử.


## 3.2. Data Engineering Reasoning

Data Engineering Reasoning phản ánh khả năng lựa chọn và triển khai giải pháp phù hợp trong môi trường dữ liệu phân tán. Khác với Logic Generation, nhiều lời giải khác nhau có thể cùng tạo ra kết quả nghiệp vụ chính xác nhưng có mức độ hiệu quả rất khác nhau khi triển khai thực tế.

Ví dụ, một phép Join trên tập dữ liệu lớn có thể được tối ưu bằng nhiều chiến lược khác nhau như Broadcast Join, Data Salting hoặc các cơ chế tối ưu thích ứng của Spark. Mặc dù các cách tiếp cận này tạo ra cùng một kết quả đầu ra, chúng có thể dẫn tới các hành vi thực thi hoàn toàn khác nhau về chi phí Shuffle, mức sử dụng bộ nhớ và khả năng chịu tải.

Vì vậy, ở cấp độ này, benchmark không đánh giá sự tương đồng về cú pháp hoặc cấu trúc mã nguồn với một lời giải tham chiếu. Thay vào đó, hệ thống đánh giá các đặc tính vận hành của chương trình khi chạy trong môi trường kiểm thử được kiểm soát, bao gồm:

- Khả năng xử lý Data Skew.

- Khả năng vận hành dưới giới hạn tài nguyên.

- Chi phí truyền dữ liệu giữa các nút (Shuffle Cost).

- Mức sử dụng bộ nhớ và dung lượng Spill.

- Độ ổn định khi xuất hiện dữ liệu đến trễ hoặc thay đổi cấu trúc dữ liệu.

Việc tách biệt hai lớp năng lực này cho phép benchmark đánh giá đồng thời khả năng sinh mã đúng chức năng và khả năng đưa ra quyết định kỹ thuật phù hợp trong các hệ thống dữ liệu phân tán quy mô lớn.

## 4. Property-Based Test Case Generation

Một trong những khó khăn lớn nhất khi xây dựng benchmark cho Big Data Engineering là tạo ra các trường hợp kiểm thử có khả năng phản ánh những điều kiện dữ liệu thường


gặp trong môi trường sản xuất. Khác với các bài toán thuật toán truyền thống, tính đúng đắn của một pipeline dữ liệu không chỉ phụ thuộc vào logic xử lý mà còn phụ thuộc mạnh vào đặc tính của dữ liệu đầu vào.

Các benchmark hiện nay thường sử dụng những tập dữ liệu mẫu được xây dựng thủ công dưới dạng CSV hoặc JSON. Cách tiếp cận này tồn tại hai hạn chế. Thứ nhất, chi phí xây dựng và bảo trì dữ liệu tăng nhanh khi benchmark mở rộng. Thứ hai, các tập dữ liệu tĩnh thường chỉ bao phủ một số ít trường hợp điển hình và khó mô phỏng các hiện tượng phổ biến trong môi trường dữ liệu lớn như dữ liệu đến trễ, phân phối lệch hoặc giá trị thiếu với mật độ cao.

Để giải quyết vấn đề này, ScalaCodeBench áp dụng tư tưởng của Property-based Testing. Thay vì lưu trữ trực tiếp dữ liệu đầu vào, hệ thống lưu trữ các đặc tả mô tả cách dữ liệu được sinh ra. Dữ liệu cụ thể chỉ được tạo trong giai đoạn xây dựng benchmark thông qua các bộ sinh dữ liệu.

## 4.1. Từ Bài toán sang Đặc tả Dữ liệu

Mỗi bài toán trong ScalaCodeBench được mô tả bởi ba thành phần:

- 1. Mô tả nghiệp vụ.

- 2. Đặc tả sinh dữ liệu.

- 3. Pipeline tham chiếu.

Trong đó, Data Generator Specification định nghĩa các thuộc tính quan trọng của dữ liệu đầu vào thay vì liệt kê trực tiếp từng bản ghi. Các thuộc tính này có thể bao gồm:

- Phân phối dữ liệu của từng trường.

- Tỷ lệ dữ liệu thiếu.

- Mức độ Data Skew.

- Tỷ lệ Late Events.


- Các trường hợp ngoại lệ liên quan tới nghiệp vụ.

Ví dụ, thay vì lưu một tập dữ liệu gồm hàng triệu giao dịch thương mại điện tử, benchmark chỉ cần lưu đặc tả:

- 80% giao dịch đến từ một quốc gia duy nhất.

- 15% sự kiện đến trễ hơn ngưỡng Watermark.

- 20% hồ sơ khách hàng thiếu trường thông tin phụ.

Từ các thuộc tính này, hệ thống có thể sinh ra nhiều tập dữ liệu khác nhau nhưng vẫn giữ nguyên bản chất của bài toán.

## 4.2. Ví dụ về Data Generator Specification

Đoạn mã dưới đây minh họa một đặc tả dữ liệu được biểu diễn bằng ScalaCheck.

*Listing 1: Ví dụ Data Generator Specification sử dụng ScalaCheck*

```
1 val countryGen: Gen[String] = Gen.frequency(
2 (80, Gen.const("US")),
3 (10, Gen.const("IN")),
4 (5, Gen.const("UK")),
5 (5, Gen.oneOf("VN", "JP", "FR"))
6 )
7
8 val eventTimeGen: Gen[Timestamp] = for {
9 now <- Gen.const(System.currentTimeMillis ())
10 isLate <- Gen.frequency ((85, false), (15, true))
11 delay <- if (isLate)
12 Gen.choose (600000L, 1800000L)
13 else
14 Gen.choose (0L, 5000L)
15 } yield new Timestamp(now - delay)
16
```


```
17 val userSessionGen: Gen[UserSession] = for {
18 id <- Gen.uuid.map(_.toString)
19 country <- countryGen
20 eventTime <- eventTimeGen
21 metadata <- Gen.option(Gen.alphaStr)
22 } yield UserSession(id, country , eventTime , metadata)
```

Đặc tả trên mô hình hóa đồng thời ba hiện tượng phổ biến trong hệ thống dữ liệu lớn:

- Data Skew thông qua phân phối khóa không đồng đều.

- Late Events thông qua các sự kiện đến sau thời gian xử lý.

- Null-heavy Data thông qua các trường dữ liệu tùy chọn.

Những hiện tượng này thường là nguyên nhân dẫn tới các vấn đề về hiệu năng hoặc tính đúng đắn trong các hệ thống xử lý dữ liệu phân tán.

## 4.3. Sinh Dataset và Ground Truth

Mặc dù sử dụng Property-based Specifications để mô tả dữ liệu, ScalaCodeBench không sinh dữ liệu ngẫu nhiên trong quá trình chấm điểm.

Trong giai đoạn xây dựng benchmark, mỗi đặc tả dữ liệu được thực thi với một hoặc nhiều Random Seed cố định. Từ đó hệ thống tạo ra:

- 1. Input Dataset.

- 2. Output Dataset được sinh bởi Reference Solution.

- 3. Metadata phục vụ đánh giá hiệu năng.

Trong quá trình đánh giá, mọi mô hình đều được chạy trên cùng dữ liệu đầu vào và được so sánh với cùng Ground Truth. Việc cố định Random Seed giúp đảm bảo khả năng tái lập kết quả và loại bỏ ảnh hưởng của yếu tố ngẫu nhiên trong quá trình chấm điểm.


## 4.4. Ý nghĩa của Property-based Generation

Vai trò của Property-based Generation không phải là thay thế Ground Truth, mà là mở rộng không gian dữ liệu có thể xuất hiện trong benchmark.

Thay vì thiết kế thủ công hàng nghìn tập dữ liệu khác nhau, người xây dựng benchmark chỉ cần định nghĩa các thuộc tính dữ liệu. Hệ thống sẽ tự động sinh ra các trường hợp kiểm thử đa dạng nhưng vẫn bảo toàn khả năng tái lập và tính nhất quán của đáp án chuẩn.

Nhờ đó, benchmark có thể đánh giá không chỉ khả năng sinh mã đúng cú pháp mà còn khả năng xử lý các điều kiện dữ liệu bất thường vốn thường xuyên xuất hiện trong các hệ thống Big Data thực tế.

## 5. Quy Trình Tự Động Hóa Sinh Bài Toán

Một yêu cầu quan trọng đối với benchmark hiện đại là khả năng mở rộng tập dữ liệu đánh giá mà không phụ thuộc vào việc thu thập thủ công các bài toán từ Internet hoặc mã nguồn sản xuất. Điều này đặc biệt quan trọng trong bối cảnh các mô hình ngôn ngữ ngày càng có nguy cơ ghi nhớ dữ liệu xuất hiện trong quá trình huấn luyện.

Để giảm thiểu hiện tượng Data Contamination đồng thời duy trì khả năng sinh ra số lượng lớn bài toán mới với chi phí thấp, ScalaCodeBench sử dụng một quy trình tổng hợp bán tự động gồm sáu bước: Logic Templates, Scenario Mutation, Data Specification Generation, Dataset Construction, Ground Truth Generation và Benchmark Packaging.


*Hình 1: Quy trình tự động hóa xây dựng Benchmark Item trong ScalaCodeBench*

## 5.1. Logic Templates

Quy trình bắt đầu từ một tập nhỏ các mẫu logic trừu tượng được xây dựng bởi chuyên gia dữ liệu. Mỗi Template đại diện cho một lớp bài toán phổ biến trong hệ thống Big Data như:

- Stateful Aggregation.

- Sliding Window Analytics.

- Incremental Upsert.

- Slowly Changing Dimensions.

- Skewed Join Processing.

Các Template chỉ mô tả bản chất xử lý dữ liệu và hoàn toàn tách biệt khỏi bất kỳ miền nghiệp vụ cụ thể nào.

## 5.2. Scenario Mutation

Từ mỗi Logic Template, một mô hình ngôn ngữ được sử dụng để tạo ra nhiều mô tả bài toán khác nhau nhưng vẫn bảo toàn logic xử lý nền tảng.

Ví dụ, cùng một Template về Stateful Aggregation có thể được diễn giải thành:


- Thống kê doanh thu theo thời gian trong thương mại điện tử.

- Đếm lượt nhấp hợp lệ trong hệ thống quảng cáo trực tuyến.

- Theo dõi nhiệt độ trung bình trong mạng cảm biến IoT.

Kết quả của bước này là một tập các Problem Statements đa dạng về ngữ cảnh nhưng tương đương về độ khó kỹ thuật.

## 5.3. Sinh Data Specification

Đối với từng bài toán, hệ thống sinh một Data Generator Specification mô tả không gian dữ liệu đầu vào.

Specification không chứa dữ liệu cụ thể mà chỉ mô tả:

- Cấu trúc bản ghi.

- Phân phối giá trị của từng trường.

- Mức độ Data Skew.

- Tỷ lệ Late Events.

- Tỷ lệ Null Values.

- Các trường hợp biên liên quan tới nghiệp vụ.

Các đặc tả này được biểu diễn bằng Property-based Generators như ScalaCheck.

## 5.4. Dataset Generation

Data Specification được thực thi với một hoặc nhiều Random Seeds cố định để sinh ra các tập dữ liệu đầu vào cụ thể.

Việc cố định seed đảm bảo dữ liệu có thể được tái tạo chính xác trong mọi lần xây dựng benchmark.


Kết quả của bước này là các Input Dataset hoàn chỉnh chứa những hiện tượng thường gặp trong môi trường sản xuất như Data Skew, Late Events hoặc Null-heavy Data.

## 5.5. Ground Truth Generation

Sau khi Input Dataset được tạo ra, hệ thống thực thi một Reference Pipeline tương ứng với Logic Template.

Pipeline này sinh ra:

- Output Dataset chuẩn.

- Các thông tin kiểm tra tính đúng đắn.

- Metadata phục vụ đánh giá hiệu năng.

Ground Truth được tạo một lần trong giai đoạn xây dựng benchmark và được sử dụng làm đáp án chuẩn trong toàn bộ quá trình đánh giá.

## 5.6. Benchmark Packaging

Ở bước cuối cùng, toàn bộ thành phần được đóng gói thành một Benchmark Item hoàn chỉnh bao gồm:

- 1. Problem Statement.

- 2. Data Specification.

- 3. Random Seed.

- 4. Ground Truth Output.

- 5. Evaluation Metadata.

Trong quá trình đánh giá, mô hình chỉ được cung cấp Problem Statement, Input Dataset sẽ được sinh lại từ Data Specification, và Random Seed. Ground Truth Output và Metadata được giữ lại cho hệ thống chấm điểm.


Cách tổ chức này cho phép ScalaCodeBench liên tục sinh ra các bài toán mới từ một số lượng nhỏ Logic Templates, đồng thời vẫn duy trì khả năng tái lập, tính nhất quán và độ tin cậy của quá trình đánh giá.

## 6. Tiêu chí đánh giá

Một nguyên tắc cốt lõi của ScalaCodeBench là phân tách giữa khả năng sinh mã đúng logic và năng lực lập luận hệ thống. Trong thực tế, một chương trình có thể tạo ra kết quả hoàn toàn chính xác nhưng vẫn không phù hợp để triển khai trong môi trường dữ liệu lớn do tiêu tốn tài nguyên quá mức hoặc không chống chịu được các điều kiện vận hành bất thường.

Do đó, ScalaCodeBench được tổ chức thành hai nhóm tác vụ độc lập, mỗi nhóm được đánh giá bằng một hệ tiêu chí riêng biệt.

## 6.1. Track A: Logic Generation

Track này đánh giá khả năng chuyển đổi yêu cầu nghiệp vụ thành mã Scala/Spark đúng về mặt chức năng. Các bài toán thuộc nhóm này tập trung vào các phép biến đổi dữ liệu, xử lý Batch hoặc Streaming cơ bản, và không yêu cầu tối ưu hóa hệ thống ở quy mô lớn.

Đối với mỗi bài toán, Property-based Data Specification được sử dụng để sinh nhiều tập dữ liệu kiểm thử từ cùng một bộ đặc tả. Một Pipeline tham chiếu (Reference Pipeline) được thực thi trên cùng tập dữ liệu nhằm tạo ra kết quả chuẩn.

Một lời giải được xem là hợp lệ khi:

- Biên dịch thành công.

- Hoàn thành thực thi trong thời gian cho phép.

- Sinh ra kết quả tương đương với Reference Pipeline trên toàn bộ tập kiểm thử.

Hiệu năng của mô hình trên Track Logic Generation được đo bằng các chỉ số quen thuộc trong lĩnh vực Code Generation:


- Pass@1: Xác suất mô hình sinh ra lời giải đúng ngay ở lần thử đầu tiên.

- Pass@k: Xác suất tồn tại ít nhất một lời giải đúng trong k lần sinh.

- Compile Success Rate: Tỷ lệ chương trình biên dịch thành công.

Các chỉ số này phản ánh khả năng hiểu yêu cầu, suy luận logic và sử dụng đúng API của mô hình.

## 6.2. Track B: Data Engineering Reasoning

Track này đánh giá năng lực thiết kế và tối ưu hóa hệ thống dữ liệu phân tán. Khác với Logic Generation, nhiều lời giải khác nhau có thể cùng tạo ra kết quả chính xác nhưng có chất lượng vận hành rất khác nhau.

Vì vậy, ScalaCodeBench không sử dụng cấu trúc mã nguồn, AST hay Physical Plan làm đáp án chuẩn. Thay vào đó, benchmark đánh giá hành vi thực tế của chương trình khi chạy trên môi trường giới hạn tài nguyên.

## 6.2.1. System Robustness

Sau khi vượt qua kiểm tra tính đúng đắn chức năng, chương trình tiếp tục được đánh giá trên nhiều kịch bản dữ liệu bất lợi được sinh tự động từ Property-based Generators:

- Data Skew.

- Null Explosion.

- Late Events trong các bài toán Streaming.

- Schema Evolution hoặc Schema Drift.

- Giới hạn bộ nhớ và tài nguyên tính toán.

Điểm Robustness được xác định bởi tỷ lệ kịch bản mà chương trình có thể hoàn thành thành công mà không gặp lỗi, timeout hoặc sập hệ thống.


## 6.2.2. Resource Efficiency

Sau khi một lời giải vượt qua các tiêu chí về Functional Correctness và Robustness, hệ thống tiếp tục đánh giá chất lượng thực thi của lời giải trên môi trường Spark phân tán giới hạn tài nguyên.

Mục tiêu của giai đoạn này không phải tìm ra lời giải nhanh nhất tuyệt đối, mà đánh giá mức độ hợp lý của các quyết định kỹ thuật mà mô hình đưa ra. Trong nhiều bài toán Big Data, nhiều lời giải có thể sinh ra cùng một kết quả đầu ra nhưng tiêu thụ tài nguyên hệ thống rất khác nhau.

Để phản ánh khía cạnh này, ScalaCodeBench thu thập dữ liệu viễn trắc (Telemetry) thông qua Spark Listener và các công cụ giám sát hệ thống.

- Shuffle Read/Write Bytes: đo lượng dữ liệu phải trao đổi giữa các Executor. Chỉ số này phản ánh mức độ tối ưu của các thao tác Join, Aggregation và Repartition. Giá trị quá cao thường cho thấy lời giải tạo ra chi phí mạng không cần thiết.

- Spill Bytes: đo lượng dữ liệu bị ghi tạm từ bộ nhớ xuống ổ đĩa khi bộ nhớ không đủ. Chỉ số này phản ánh áp lực bộ nhớ của thuật toán. Các lời giải có Spill lớn thường khó mở rộng trên dữ liệu kích thước lớn.

- Execution Time: tổng thời gian hoàn thành tác vụ trên cùng môi trường thực thi. Chỉ số này được sử dụng như một thước đo tổng hợp về hiệu quả vận hành.

- Task Duration Variance: đo mức độ chênh lệch thời gian thực thi giữa các Task. Giá trị cao thường là dấu hiệu của Data Skew hoặc phân phối tải không đồng đều giữa các Executor.

- Peak Memory Usage: mức sử dụng bộ nhớ cực đại trong quá trình thực thi. Chỉ số này giúp phát hiện các lời giải có nguy cơ gây Out-of-Memory khi quy mô dữ liệu tiếp tục tăng.

Các chỉ số này phản ánh chất lượng của các quyết định kỹ thuật như Broadcast Join, xử lý Data Skew, chiến lược phân vùng dữ liệu hoặc quản lý trạng thái trong Spark Streaming.


## 6.3. Điểm số tổng hợp

Kết quả cuối cùng của ScalaCodeBench không dựa trên việc đối sánh mã nguồn hoặc so khớp kế hoạch thực thi. Thay vào đó, benchmark đánh giá mô hình trên hai chiều năng lực độc lập:

- 1. Logic Generation: Mô hình có sinh ra chương trình đúng hay không?

- 2. Data Engineering Reasoning: Chương trình đó có vận hành hiệu quả và ổn định trên môi trường dữ liệu lớn hay không?

Cách tiếp cận này cho phép nhiều chiến lược triển khai khác nhau cùng được công nhận, miễn là chúng đạt được tính đúng đắn chức năng và đáp ứng các yêu cầu vận hành của hệ thống phân tán.


## Tài liệu tham khảo

- [1] Chen, M., Tworek, J., Jun, H., Yuan, Q., ... & Zaremba, W. Evaluating Large Language Models Trained on Code. arXiv preprint arXiv:2107.03374 (2021).

- [2] Austin, J., Odena, A., Nye, M., Bosma, M., ... & Sutton, C. Program Synthesis with Large Language Models. arXiv preprint arXiv:2108.07732 (2021).

- [3] Lai, Y., Li, C., Wang, Y., ... & Yin, J. DS-1000: A Natural and Reliable Benchmark for Data Science Code Generation. In: ICML (2023).

- [4] Zhu, Q., Li, Y., & Chen, H. (2024). BigCodeBench: Benchmarking Code Generation with Diverse Function Calls and Complex Instructions. In: ICLR (2025).

- [5] Jain, N., Vaidyanath, A., Iyer, A., ... & Singh, S. LiveCodeBench: Holistic and Contamination Free Evaluation of Large Language Models for Code. In: ICLR (2025).

- [6] Jimenez, C. E., Wettig, A., Majumder, B. P., ... & Yao, S. SWE-bench: Can Language Models Resolve Real-World GitHub Issues?. In: ICLR (2024).
